"""The database: write path, read path, recovery and background work.

Concurrency model
-----------------
``_write_lock`` serializes writers. It is held across the log append and the
memtable insert, so log order equals sequence order. ``_mu`` guards all
other state; ``_cond`` (on ``_mu``) wakes the background thread and writers
waiting for room. Lock order: ``_write_lock`` before ``_mu``.

A writer assigns sequence numbers under ``_mu``, appends to the log and
inserts into the memtable without it, then publishes ``_last_seq`` under
``_mu``. Readers capture ``_last_seq`` as their snapshot, so they never see a
partially applied batch.

One background thread does all flushes and compactions, so only it (or
:meth:`DB.__init__`, before it starts) ever installs a new version. It
releases ``_mu`` during I/O.

Releasing references from finalizers
------------------------------------
Iterators and snapshots may be released from ``__del__``, which can run at
any allocation, including inside a block that already holds ``_mu``. They
therefore never block on ``_mu``: they queue the release and apply it only if
the lock is free. Queued releases are applied whenever ``_mu`` is next taken.
Delaying a release only delays deleting obsolete files.
"""

from __future__ import annotations

import contextlib
import heapq
import itertools
import logging
import os
import threading
import time
from collections import deque
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field

from strata import batch as batchcodec
from strata.batch import WriteBatch, to_bytes
from strata.cache import BlockCache
from strata.compaction import BaseLevelChecker, Compaction, pick_compaction
from strata.errors import BackgroundError, ClosedError, CorruptionError
from strata.fileio import FileLock
from strata.keys import KIND_DELETE, KIND_SET, Entry
from strata.manifest import Manifest, TableRecord, read_manifest, write_manifest
from strata.memtable import Memtable
from strata.metrics import LevelMetrics, Metrics
from strata.options import Options
from strata.sstable import TableMeta, TableOptions, TableReader, TableWriter
from strata.version import NUM_LEVELS, FileMeta, Version, VersionEdit, apply_edit
from strata.wal import WalWriter, replay

log = logging.getLogger("strata")

LOCK_FILE = "LOCK"


def log_file_name(num: int) -> str:
    return f"{num:06d}.log"


def table_file_name(num: int) -> str:
    return f"{num:06d}.sst"


def parse_file_name(name: str) -> tuple[str, int] | None:
    """``"000012.log"`` -> ``("log", 12)``; None for other files."""
    stem, dot, ext = name.partition(".")
    if dot and ext in ("log", "sst") and stem.isdigit():
        return ext, int(stem)
    return None


def prefix_end(prefix: bytes) -> bytes | None:
    """The smallest key greater than every key starting with ``prefix``."""
    stripped = prefix.rstrip(b"\xff")
    if not stripped:
        return None
    return stripped[:-1] + bytes((stripped[-1] + 1,))


@dataclass
class _Immutable:
    mem: Memtable
    log_num: int


@dataclass
class _ManualCompaction:
    """Progress of a :meth:`DB.compact` request, advanced by the background
    thread one level at a time."""

    next_level: int = 0
    target: int | None = None  # deepest level to compact into, fixed at the first step
    done: bool = False
    error: BaseException | None = None


@dataclass
class _Stats:
    user_bytes: int = 0
    wal_bytes: int = 0
    flushes: int = 0
    compactions: int = 0
    trivial_moves: int = 0
    write_stalls: int = 0
    write_slowdowns: int = 0
    level_compactions: list[int] = field(default_factory=lambda: [0] * NUM_LEVELS)
    level_read: list[int] = field(default_factory=lambda: [0] * NUM_LEVELS)
    level_written: list[int] = field(default_factory=lambda: [0] * NUM_LEVELS)


class DB:
    """An embedded, persistent, ordered key-value store.

    Keys and values are bytes. All methods are thread-safe. Use as a context
    manager, or call :meth:`close` when done::

        with strata.open("data") as db:
            db.put(b"k", b"v")
            assert db.get(b"k") == b"v"
    """

    def __init__(self, path: str | os.PathLike[str], options: Options | None = None) -> None:
        self.path = os.fspath(path)
        self.options = options or Options()
        os.makedirs(self.path, exist_ok=True)
        self._file_lock = FileLock(os.path.join(self.path, LOCK_FILE))

        self._write_lock = threading.Lock()
        self._mu = threading.Lock()
        self._cond = threading.Condition(self._mu)
        self._pending_unrefs: deque[Version] = deque()
        self._pending_snapshot_releases: deque[int] = deque()

        opts = self.options
        self._cache = BlockCache(opts.block_cache_size) if opts.block_cache_size else None
        self._table_opts = TableOptions(
            block_size=opts.block_size,
            bloom_bits_per_key=opts.bloom_bits_per_key,
            compression=opts.compression,
        )

        self._mem = Memtable()
        self._mem_log = 0
        self._wal: WalWriter | None = None
        self._imm: list[_Immutable] = []
        self._current: Version | None = None
        self._log_num = 0
        self._last_seq = 0
        self._next_file = 1
        self._compact_pointers: list[tuple[bytes, int] | None] = [None] * NUM_LEVELS
        self._snapshots: dict[int, int] = {}  # snapshot id -> seq, in creation order
        self._snapshot_ids = itertools.count(1)
        self._bg_error: BaseException | None = None
        self._bg_active = False
        self._manual: _ManualCompaction | None = None
        self._closing = False
        self._closed = False
        self._stats = _Stats()

        try:
            self._recover()
        except BaseException:
            self._closing = True
            if self._wal is not None:
                self._wal.close()
            if self._current is not None:
                with self._mu:
                    self._unref_locked(self._current)
            self._file_lock.release()
            raise

        self._bg_thread = threading.Thread(
            target=self._background_loop, name="strata-background", daemon=True
        )
        self._bg_thread.start()

    # ------------------------------------------------------------------ helpers

    def _file(self, name: str) -> str:
        return os.path.join(self.path, name)

    @contextlib.contextmanager
    def _unlocked(self) -> Iterator[None]:
        """Temporarily release ``_mu`` (which the caller holds)."""
        self._mu.release()
        try:
            yield
        finally:
            self._mu.acquire()

    def _check_writable_locked(self) -> None:
        if self._closing:
            raise ClosedError("database is closed")
        if self._bg_error is not None:
            raise BackgroundError(
                f"a background operation failed; reopen the database: {self._bg_error!r}"
            ) from self._bg_error

    def _new_file_num_locked(self) -> int:
        num = self._next_file
        self._next_file += 1
        return num

    def _new_file_num(self) -> int:
        with self._mu:
            return self._new_file_num_locked()

    # --------------------------------------------------------------- refcounts

    def _new_version_locked(self, levels: list[list[FileMeta]]) -> Version:
        v = Version(levels, self.options)
        for f in v.files():
            f.refs += 1
        v.refs = 1
        return v

    def _unref_locked(self, v: Version, delete_obsolete: bool = True) -> None:
        v.refs -= 1
        if v.refs > 0:
            return
        assert v.refs == 0, "version reference count went negative"
        for f in v.files():
            f.refs -= 1
            if f.refs == 0:
                self._release_table(f, delete_obsolete)

    def _release_table(self, f: FileMeta, delete: bool) -> None:
        """Close a table no version references any more and, if ``delete``,
        remove its file. A table the current version still lists is never
        removed: that happens only when the current version itself is
        released, at close, and its tables are live data."""
        f.reader.close()
        current = self._current
        if not delete or (current is not None and f.num in current.file_nums):
            return
        try:
            os.remove(self._file(table_file_name(f.num)))
            log.debug("deleted obsolete table %06d", f.num)
        except FileNotFoundError:
            pass
        except OSError as e:
            log.warning("could not delete obsolete table %06d: %s", f.num, e)

    def _drain_locked(self) -> None:
        while self._pending_unrefs:
            self._unref_locked(self._pending_unrefs.popleft())
        while self._pending_snapshot_releases:
            self._snapshots.pop(self._pending_snapshot_releases.popleft(), None)

    def _unref(self, v: Version) -> None:
        """Release a version without ever blocking (see module docstring)."""
        self._pending_unrefs.append(v)
        if self._mu.acquire(blocking=False):
            try:
                self._drain_locked()
            finally:
                self._mu.release()

    def _release_snapshot(self, snapshot_id: int) -> None:
        self._pending_snapshot_releases.append(snapshot_id)
        if self._mu.acquire(blocking=False):
            try:
                self._drain_locked()
            finally:
                self._mu.release()

    # ---------------------------------------------------------------- recovery

    def _recover(self) -> None:
        m = read_manifest(self.path) or Manifest()
        if len(m.levels) > NUM_LEVELS:
            raise CorruptionError(f"manifest lists {len(m.levels)} levels, at most {NUM_LEVELS}")
        levels: list[list[FileMeta]] = [[] for _ in range(NUM_LEVELS)]
        try:
            for level, records in enumerate(m.levels):
                for rec in records:
                    levels[level].append(self._open_table(rec.num, rec))
        except BaseException:
            for f in itertools.chain.from_iterable(levels):
                f.reader.close()
            raise
        with self._mu:
            self._current = self._new_version_locked(levels)
        for i, ptr in enumerate(m.compact_pointers[:NUM_LEVELS]):
            self._compact_pointers[i] = ptr
        self._next_file = max(m.next_file, 1)
        self._last_seq = m.last_seq

        logs = []
        for name in os.listdir(self.path):
            parsed = parse_file_name(name)
            if parsed is None:
                continue
            kind, num = parsed
            self._next_file = max(self._next_file, num + 1)
            if kind == "log" and num >= m.log_num:
                logs.append(num)

        recovered = Memtable()
        for num in sorted(logs):
            self._replay_log(num, recovered)

        new_log = self._new_file_num_locked()
        self._wal = WalWriter(self._file(log_file_name(new_log)))
        self._mem_log = new_log

        edit = VersionEdit()
        if not recovered.empty:
            meta = self._build_table(self._new_file_num_locked(), recovered.iter_from())
            if meta is not None:
                edit.add_file(0, meta)
                self._stats.level_written[0] += meta.size
        with self._mu:
            self._log_and_apply_locked(edit, new_log)
        self._remove_obsolete_files()

    def _replay_log(self, num: int, mem: Memtable) -> None:
        def apply(payload: bytes) -> None:
            seq, ops = batchcodec.decode(payload)  # validates the whole batch first
            for i, (kind, key, value) in enumerate(ops):
                mem.add(seq + i, kind, key, value)
            if ops:
                self._last_seq = max(self._last_seq, seq + len(ops) - 1)

        name = log_file_name(num)
        try:
            res = replay(self._file(name), apply)
        except CorruptionError as e:
            raise CorruptionError(f"replaying {name}: {e}") from e
        if res.torn_tail:
            log.warning(
                "%s: discarded an incomplete record at offset %d (crash during a write)",
                name,
                res.valid_bytes,
            )

    def _remove_obsolete_files(self) -> None:
        """Delete logs that are fully flushed and tables the manifest does not
        list (left behind by a crash mid-flush or mid-compaction)."""
        assert self._current is not None
        live = {f.num for f in self._current.files()}
        for name in os.listdir(self.path):
            parsed = parse_file_name(name)
            obsolete = name.endswith(".tmp")
            if parsed is not None:
                kind, num = parsed
                obsolete = (kind == "log" and num < self._log_num) or (
                    kind == "sst" and num not in live
                )
            if obsolete:
                log.info("removing obsolete file %s", name)
                with contextlib.suppress(FileNotFoundError):
                    os.remove(self._file(name))

    # ------------------------------------------------------------ table files

    def _open_table(self, num: int, meta: TableMeta | TableRecord) -> FileMeta:
        reader = TableReader(self._file(table_file_name(num)), num, self._cache)
        return FileMeta(
            num=num,
            size=meta.size,
            entries=meta.entries,
            smallest=meta.smallest,
            smallest_seq=meta.smallest_seq,
            largest=meta.largest,
            largest_seq=meta.largest_seq,
            min_seq=meta.min_seq,
            max_seq=meta.max_seq,
            reader=reader,
        )

    def _build_table(self, num: int, entries: Iterable[Entry]) -> FileMeta | None:
        """Write ``entries`` to a new table; None if there were none."""
        writer: TableWriter | None = None
        try:
            for key, nseq, kind, value in entries:
                if writer is None:
                    writer = TableWriter(self._file(table_file_name(num)), self._table_opts)
                writer.add(key, -nseq, kind, value)
            if writer is None:
                return None
            meta = writer.finish()
        except BaseException:
            if writer is not None:
                writer.abort()
            raise
        return self._open_table(num, meta)

    # ---------------------------------------------------------------- manifest

    def _log_and_apply_locked(self, edit: VersionEdit, log_num: int) -> None:
        """Persist and install ``current + edit``. Holds ``_mu`` except while
        writing the manifest. Only the background thread (or recovery) calls
        this, so versions are never installed concurrently."""
        assert self._current is not None
        levels = apply_edit(self._current, edit)
        if edit.compact_pointer is not None:
            level, pos = edit.compact_pointer
            self._compact_pointers[level] = pos
        v = self._new_version_locked(levels)
        m = Manifest(
            next_file=self._next_file,
            last_seq=self._last_seq,
            log_num=log_num,
            levels=[
                [
                    TableRecord(
                        f.num,
                        f.size,
                        f.entries,
                        f.smallest,
                        f.smallest_seq,
                        f.largest,
                        f.largest_seq,
                        f.min_seq,
                        f.max_seq,
                    )
                    for f in files
                ]
                for files in levels
            ],
            compact_pointers=list(self._compact_pointers),
        )
        try:
            with self._unlocked():
                write_manifest(self.path, m)
        except BaseException:
            # The new manifest may or may not have reached disk, so the new
            # tables must stay: recovery deletes them if they are unlisted.
            self._unref_locked(v, delete_obsolete=False)
            raise
        old, self._current = self._current, v
        self._log_num = log_num
        self._unref_locked(old)

    # -------------------------------------------------------------- write path

    def put(self, key: bytes, value: bytes, *, sync: bool | None = None) -> None:
        """Set ``key`` to ``value``."""
        self.write(WriteBatch().put(key, value), sync=sync)

    def delete(self, key: bytes, *, sync: bool | None = None) -> None:
        """Remove ``key``. Deleting a missing key is not an error."""
        self.write(WriteBatch().delete(key), sync=sync)

    def write(self, batch: WriteBatch, *, sync: bool | None = None) -> None:
        """Apply ``batch`` atomically. With ``sync=True`` (default:
        ``Options.sync``) the log is fsynced before returning, so the write
        survives power loss; otherwise it survives a process crash."""
        if not len(batch):
            return
        if sync is None:
            sync = self.options.sync
        with self._write_lock:
            with self._mu:
                self._make_room_for_write(force=False)
                seq = self._last_seq + 1
                mem, wal = self._mem, self._wal
            assert wal is not None
            payload = batch.encode(seq)
            try:
                wal.append(payload)
                if sync:
                    wal.sync()
            except BaseException as e:
                # The log may now end in a partial record; appending after it
                # would hide later records from recovery. Stop accepting writes.
                with self._mu:
                    self._bg_error = self._bg_error or e
                    self._cond.notify_all()
                raise
            for i, (kind, key, value) in enumerate(batch):
                mem.add(seq + i, kind, key, value)
            with self._mu:
                self._last_seq = seq + len(batch) - 1
                self._stats.user_bytes += len(payload)
                self._stats.wal_bytes += len(payload) + 8

    def _make_room_for_write(self, force: bool) -> None:
        """Ensure the memtable can take a write, rotating it when full and
        applying back-pressure when flushing or compaction fall behind.
        With ``force``, rotate any non-empty memtable."""
        allow_delay = not force
        stalled = False
        while True:
            self._check_writable_locked()
            assert self._current is not None
            l0 = len(self._current.levels[0])
            if allow_delay and l0 >= self.options.l0_slowdown_writes_trigger:
                # Delay each write a little rather than stalling one for long.
                allow_delay = False
                self._stats.write_slowdowns += 1
                with self._unlocked():
                    time.sleep(0.001)
                continue
            if force:
                if self._mem.empty:
                    return
            elif self._mem.size < self.options.memtable_size:
                return
            if (
                len(self._imm) >= self.options.max_immutable_memtables
                or l0 >= self.options.l0_stop_writes_trigger
            ):
                if not stalled:
                    self._stats.write_stalls += 1
                    stalled = True
                self._cond.wait()
                continue
            self._rotate_memtable_locked()
            force = False

    def _rotate_memtable_locked(self) -> None:
        num = self._next_file
        new_wal = WalWriter(self._file(log_file_name(num)))
        self._next_file += 1
        assert self._wal is not None
        try:
            self._wal.close()
        except BaseException as e:
            new_wal.close()
            with contextlib.suppress(OSError):
                os.remove(new_wal.path)
            self._bg_error = self._bg_error or e
            raise
        self._imm.append(_Immutable(self._mem, self._mem_log))
        self._mem = Memtable()
        self._mem_log = num
        self._wal = new_wal
        self._cond.notify_all()

    def flush(self) -> None:
        """Write the memtable to a level-0 table and wait for it to finish."""
        with self._write_lock, self._mu:
            self._make_room_for_write(force=True)
            target = self._imm[-1].log_num if self._imm else None
        if target is None:
            return
        with self._mu:
            while self._imm and self._imm[0].log_num <= target:
                self._check_writable_locked()
                self._cond.wait()

    def wait_for_compactions(self) -> None:
        """Block until all flushes and compactions that are due have run."""
        with self._mu:
            while True:
                self._check_writable_locked()
                if not (self._bg_active or self._work_due_locked()):
                    return
                self._cond.wait()

    def compact(self) -> None:
        """Merge everything written so far down into the deepest level that
        holds data, discarding overwritten values and deletions that no open
        snapshot can still see.

        Background compaction only runs when a level outgrows its budget, so
        after bulk deletes the deleted data can linger on disk; this reclaims
        it. Blocks until done. It runs one level at a time on the background
        thread, so flushes are not delayed by it, but it rewrites data and can
        take a while on a large database.
        """
        self.flush()
        job = _ManualCompaction()
        with self._mu:
            while self._manual is not None:  # one manual compaction at a time
                self._check_writable_locked()
                self._cond.wait()
            self._manual = job
            self._cond.notify_all()
            while not job.done:
                self._check_writable_locked()
                self._cond.wait()
        if job.error is not None:
            raise BackgroundError(f"manual compaction failed: {job.error!r}") from job.error

    # ----------------------------------------------------------- background

    def _background_loop(self) -> None:
        with self._mu:
            while True:
                while not self._closing and self._bg_error is None and not self._work_due_locked():
                    self._cond.wait(timeout=1.0)
                    self._drain_locked()
                if self._closing or self._bg_error is not None:
                    return
                self._bg_active = True
                try:
                    if self._imm:
                        self._flush_oldest_locked()
                    elif self._manual is not None:
                        self._manual_compaction_step_locked()
                    else:
                        self._compact_locked()
                except Exception as e:
                    if not self._closing:
                        log.exception("background work failed; writes are disabled")
                        self._bg_error = e
                finally:
                    self._bg_active = False
                    self._cond.notify_all()

    def _work_due_locked(self) -> bool:
        assert self._current is not None
        return bool(self._imm) or self._manual is not None or self._current.score >= 1

    def _flush_oldest_locked(self) -> None:
        imm = self._imm[0]
        num = self._new_file_num_locked()
        start = time.monotonic()
        with self._unlocked():
            meta = self._build_table(num, imm.mem.iter_from())
        edit = VersionEdit()
        if meta is not None:
            edit.add_file(0, meta)
        # The oldest log still needed is the next memtable's.
        next_log = self._imm[1].log_num if len(self._imm) > 1 else self._mem_log
        self._log_and_apply_locked(edit, next_log)
        self._imm.pop(0)
        self._stats.flushes += 1
        if meta is not None:
            self._stats.level_compactions[0] += 1
            self._stats.level_written[0] += meta.size
            log.debug(
                "flushed memtable to table %06d (%d entries, %d bytes) in %.0f ms",
                num,
                meta.entries,
                meta.size,
                1000 * (time.monotonic() - start),
            )
        with self._unlocked():
            try:
                os.remove(self._file(log_file_name(imm.log_num)))
            except OSError as e:
                log.warning("could not delete flushed log %06d: %s", imm.log_num, e)

    def _smallest_snapshot_locked(self) -> int:
        self._drain_locked()
        return next(iter(self._snapshots.values()), self._last_seq)

    def _compact_locked(self) -> None:
        assert self._current is not None
        c = pick_compaction(self._current, self._compact_pointers)
        if c is not None:
            self._execute_compaction_locked(c, allow_trivial_move=True)

    def _manual_compaction_step_locked(self) -> None:
        """Run one step of :meth:`compact`.

        With ``target`` the deepest level holding data when the compaction
        began, each step merges every table of one level ``l < target`` into
        level ``l + 1``, top down. The last step merges level ``target - 1``
        together with *every* table of ``target``, not just the overlapping
        ones, so the bottom level is rewritten even when nothing lies above
        it: that is what discards versions left behind there earlier, e.g.
        while a snapshot was open. Tables flushed meanwhile are left to
        automatic compaction.
        """
        job = self._manual
        assert job is not None and self._current is not None
        try:
            v = self._current
            if job.target is None:
                deepest = max((lvl for lvl in range(NUM_LEVELS) if v.levels[lvl]), default=0)
                job.target = max(deepest, 1)
            last = job.target - 1
            level = job.next_level
            while level < last and not v.levels[level]:
                level += 1
            inputs = list(v.levels[level])
            if level == last:
                overlapping = list(v.levels[job.target])
            else:
                lo = min(f.smallest for f in inputs)
                hi = max(f.largest for f in inputs)
                overlapping = v.overlapping(level + 1, lo, hi)
            if inputs or overlapping:
                # Never a trivial move: moving a table down unchanged would
                # carry its tombstones and shadowed versions along.
                c = Compaction(level, v, inputs, overlapping)
                self._execute_compaction_locked(c, allow_trivial_move=False)
            if level == last:
                job.done = True
                self._manual = None
            else:
                job.next_level = level + 1
        except BaseException as e:
            job.error = e
            job.done = True
            self._manual = None
            raise

    def _execute_compaction_locked(self, c: Compaction, allow_trivial_move: bool) -> None:
        c.version.refs += 1
        try:
            edit = VersionEdit()
            for f in c.inputs:
                edit.delete_file(c.level, f)
            if c.inputs:
                edit.compact_pointer = (c.level, max(f.largest_pos for f in c.inputs))
            if allow_trivial_move and c.is_trivial_move():
                edit.add_file(c.output_level, c.inputs[0])
                self._log_and_apply_locked(edit, self._log_num)
                self._stats.trivial_moves += 1
                log.debug("moved table %06d to L%d", c.inputs[0].num, c.output_level)
                return
            for f in c.overlapping:
                edit.delete_file(c.output_level, f)
            smallest_snapshot = self._smallest_snapshot_locked()
            start = time.monotonic()
            with self._unlocked():
                outputs, dropped = self._run_compaction(c, smallest_snapshot)
            for f in outputs:
                edit.add_file(c.output_level, f)
            self._log_and_apply_locked(edit, self._log_num)
            written = sum(f.size for f in outputs)
            st = self._stats
            st.compactions += 1
            st.level_compactions[c.output_level] += 1
            st.level_read[c.output_level] += c.input_bytes
            st.level_written[c.output_level] += written
            log.debug(
                "compacted L%d->L%d: %d+%d tables (%d bytes) -> %d tables (%d bytes), "
                "dropped %d entries, %.0f ms",
                c.level,
                c.output_level,
                len(c.inputs),
                len(c.overlapping),
                c.input_bytes,
                len(outputs),
                written,
                dropped,
                1000 * (time.monotonic() - start),
            )
        finally:
            self._unref_locked(c.version)

    def _run_compaction(self, c: Compaction, smallest_snapshot: int) -> tuple[list[FileMeta], int]:
        """Merge the inputs into new tables for the output level, dropping
        versions no reader can see. Runs without ``_mu``.

        An entry is dropped when a newer version of the same key is visible to
        every snapshot, or when it is a tombstone visible to every snapshot
        and no deeper level holds the key. Output tables are only split
        between different user keys, which keeps levels >= 1 free of
        overlaps even on a single key.
        """
        sources: list[Iterator[Entry]] = [
            f.reader.iter_from(None, fill_cache=False) for f in c.inputs
        ]
        if c.overlapping:
            sources.append(_concat(c.overlapping, None, fill_cache=False))
        base_level = BaseLevelChecker(c.version, c.output_level + 1)
        target = self.options.target_file_size
        outputs: list[FileMeta] = []
        writer: TableWriter | None = None
        writer_num = 0
        dropped = 0
        current_key: bytes | None = None
        last_seq_for_key: int | None = None  # None: no newer version of this key yet

        def finish_writer() -> None:
            nonlocal writer
            assert writer is not None
            meta = writer.finish()
            writer = None
            outputs.append(self._open_table(writer_num, meta))

        try:
            for n, (key, nseq, kind, value) in enumerate(heapq.merge(*sources)):
                if n & 1023 == 0 and self._closing:
                    raise ClosedError("compaction interrupted by close")
                seq = -nseq
                if key != current_key:
                    if writer is not None and writer.estimated_size() >= target:
                        finish_writer()
                    current_key = key
                    last_seq_for_key = None
                if last_seq_for_key is not None and last_seq_for_key <= smallest_snapshot:
                    drop = True  # shadowed by a newer version every reader sees
                elif (
                    kind == KIND_DELETE
                    and seq <= smallest_snapshot
                    and base_level.is_base_level(key)
                ):
                    drop = True  # tombstone with nothing left to hide
                else:
                    drop = False
                last_seq_for_key = seq
                if drop:
                    dropped += 1
                    continue
                if writer is None:
                    writer_num = self._new_file_num()
                    writer = TableWriter(self._file(table_file_name(writer_num)), self._table_opts)
                writer.add(key, seq, kind, value)
            if writer is not None:
                finish_writer()
        except BaseException:
            if writer is not None:
                writer.abort()
            for f in outputs:
                f.reader.close()
                with contextlib.suppress(OSError):
                    os.remove(self._file(table_file_name(f.num)))
            raise
        return outputs, dropped

    # --------------------------------------------------------------- read path

    def _acquire(self, snapshot: Snapshot | None) -> tuple[int, list[Memtable], Version]:
        """Pin the state a read needs: sequence number, memtables (newest
        first) and version."""
        with self._mu:
            self._drain_locked()
            if self._closed:
                raise ClosedError("database is closed")
            if snapshot is None:
                seq = self._last_seq
            elif snapshot.closed:
                raise ClosedError("snapshot is closed")
            else:
                seq = snapshot.seq
            mems = [self._mem]
            mems.extend(imm.mem for imm in reversed(self._imm))
            v = self._current
            assert v is not None
            v.refs += 1
        return seq, mems, v

    def get(self, key: bytes, default: bytes | None = None) -> bytes | None:
        """Return the value of ``key``, or ``default`` if it is absent."""
        return self._get(to_bytes(key, "key"), None, default)

    def _get(self, key: bytes, snapshot: Snapshot | None, default: bytes | None) -> bytes | None:
        seq, mems, v = self._acquire(snapshot)
        try:
            for mem in mems:
                hit = mem.get(key, seq)
                if hit is not None:
                    return hit[1] if hit[0] == KIND_SET else default
            entry = v.get(key, seq)
        finally:
            self._unref(v)
        if entry is None or entry[2] == KIND_DELETE:
            return default
        return entry[3]

    def __getitem__(self, key: bytes) -> bytes:
        value = self.get(key)
        if value is None:
            raise KeyError(key)
        return value

    def __setitem__(self, key: bytes, value: bytes) -> None:
        self.put(key, value)

    def __contains__(self, key: object) -> bool:
        return self.get(key) is not None  # type: ignore[arg-type]

    def scan(
        self,
        start: bytes | None = None,
        end: bytes | None = None,
        *,
        prefix: bytes | None = None,
        fill_cache: bool = True,
    ) -> ScanIterator:
        """Iterate ``(key, value)`` pairs with ``start <= key < end`` in key
        order, or the pairs whose key starts with ``prefix``.

        The scan reads a consistent snapshot taken when ``scan`` is called;
        concurrent writes are not observed. Close the iterator (or use it as
        a context manager) to release its resources promptly.
        """
        return self._scan(None, start, end, prefix, fill_cache)

    def _scan(
        self,
        snapshot: Snapshot | None,
        start: bytes | None,
        end: bytes | None,
        prefix: bytes | None,
        fill_cache: bool,
    ) -> ScanIterator:
        if prefix is not None:
            if start is not None or end is not None:
                raise ValueError("pass either prefix or start/end, not both")
            start = to_bytes(prefix, "prefix")
            end = prefix_end(start)
        else:
            start = None if start is None else to_bytes(start, "start")
            end = None if end is None else to_bytes(end, "end")
        seq, mems, v = self._acquire(snapshot)
        sources: list[Iterator[Entry]] = [m.iter_from(start) for m in mems]
        sources.extend(f.reader.iter_from(start, fill_cache) for f in v.levels[0])
        for level in range(1, NUM_LEVELS):
            files = v.levels[level]
            if files:
                first = 0 if start is None else v.find_start(level, start)
                sources.append(_concat(files[first:], start, fill_cache))
        return ScanIterator(self, v, _visible(heapq.merge(*sources), seq, end))

    def snapshot(self) -> Snapshot:
        """Capture a consistent, read-only view of the database."""
        with self._mu:
            self._drain_locked()
            if self._closed:
                raise ClosedError("database is closed")
            sid = next(self._snapshot_ids)
            self._snapshots[sid] = self._last_seq
            return Snapshot(self, sid, self._last_seq)

    # ------------------------------------------------------------ introspection

    def metrics(self) -> Metrics:
        with self._mu:
            self._drain_locked()
            if self._closed:
                raise ClosedError("database is closed")
            v = self._current
            assert v is not None
            st = self._stats
            m = Metrics(
                levels=[
                    LevelMetrics(
                        files=len(v.levels[i]),
                        size=v.level_size(i),
                        score=v.scores[i],
                        compactions=st.level_compactions[i],
                        bytes_read=st.level_read[i],
                        bytes_written=st.level_written[i],
                    )
                    for i in range(NUM_LEVELS)
                ],
                memtable_size=self._mem.size,
                memtable_entries=self._mem.count,
                immutable_memtables=len(self._imm),
                last_seq=self._last_seq,
                snapshots=len(self._snapshots),
                user_bytes=st.user_bytes,
                wal_bytes=st.wal_bytes,
                flushes=st.flushes,
                compactions=st.compactions,
                trivial_moves=st.trivial_moves,
                write_stalls=st.write_stalls,
                write_slowdowns=st.write_slowdowns,
                filter_skips=sum(f.reader.filter_skips for f in v.files()),
                background_error=None if self._bg_error is None else repr(self._bg_error),
            )
        if self._cache is not None:
            m.cache_hits, m.cache_misses, m.cache_size = (
                self._cache.hits,
                self._cache.misses,
                self._cache.used,
            )
        return m

    # ------------------------------------------------------------------- close

    def close(self) -> None:
        """Stop background work and release all resources. Data in the
        memtable is already in the log, so nothing is flushed. Calling close
        again is a no-op."""
        with self._mu:
            if self._closing:
                return
            self._closing = True
            self._cond.notify_all()
        self._bg_thread.join()
        error: BaseException | None = None
        with self._write_lock, self._mu:
            self._drain_locked()
            try:
                assert self._wal is not None
                self._wal.close()
            except OSError as e:
                error = e
            assert self._current is not None
            self._unref_locked(self._current)
            self._closed = True
        self._file_lock.release()
        if error is not None:
            raise error

    @property
    def closed(self) -> bool:
        return self._closing

    def __enter__(self) -> DB:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        state = "closed" if self._closing else "open"
        return f"<strata.DB {self.path!r} ({state})>"


def _visible(
    entries: Iterator[Entry], seq: int, end: bytes | None
) -> Iterator[tuple[bytes, bytes]]:
    """Collapse a merged entry stream to the live ``(key, value)`` pairs a
    reader at ``seq`` sees: the newest visible version of each key, skipping
    tombstones."""
    last: bytes | None = None
    for key, nseq, kind, value in entries:
        if end is not None and key >= end:
            return
        if key == last or -nseq > seq:
            continue
        last = key
        if kind == KIND_SET:
            yield key, value


def _concat(files: list[FileMeta], start: bytes | None, fill_cache: bool) -> Iterator[Entry]:
    """Iterate a run of non-overlapping tables in order, opening each lazily."""
    for i, f in enumerate(files):
        yield from f.reader.iter_from(start if i == 0 else None, fill_cache)


class ScanIterator:
    """Iterator over ``(key, value)`` pairs returned by :meth:`DB.scan`.

    It pins the tables it reads until exhausted or closed.
    """

    __slots__ = ("_db", "_gen", "_version")

    def __init__(self, db: DB, version: Version, gen: Iterator[tuple[bytes, bytes]]) -> None:
        self._db: DB | None = db
        self._version: Version | None = version
        self._gen: Iterator[tuple[bytes, bytes]] | None = gen

    def __iter__(self) -> ScanIterator:
        return self

    def __next__(self) -> tuple[bytes, bytes]:
        if self._gen is None:
            raise StopIteration
        try:
            return next(self._gen)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        if self._version is not None and self._db is not None:
            version, self._version = self._version, None
            self._gen = None
            self._db._unref(version)

    def __enter__(self) -> ScanIterator:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


class Snapshot:
    """A consistent, read-only view of the database at one point in time.

    While a snapshot is open, compaction keeps every version it can see, so
    close snapshots when done (or use them as context managers).
    """

    __slots__ = ("_closed", "_db", "_id", "seq")

    def __init__(self, db: DB, snapshot_id: int, seq: int) -> None:
        self._db = db
        self._id = snapshot_id
        self.seq = seq
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def get(self, key: bytes, default: bytes | None = None) -> bytes | None:
        return self._db._get(to_bytes(key, "key"), self, default)

    def scan(
        self,
        start: bytes | None = None,
        end: bytes | None = None,
        *,
        prefix: bytes | None = None,
        fill_cache: bool = True,
    ) -> ScanIterator:
        return self._db._scan(self, start, end, prefix, fill_cache)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._db._release_snapshot(self._id)

    def __enter__(self) -> Snapshot:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


def open_db(path: str | os.PathLike[str], options: Options | None = None, **kwargs: object) -> DB:
    """Open (creating if needed) the database in directory ``path``.

    Options may be passed as an :class:`Options` or as keyword arguments::

        db = strata.open("data", memtable_size=8 << 20, compression="zlib")
    """
    if kwargs:
        if options is not None:
            raise TypeError("pass either options or keyword arguments, not both")
        options = Options(**kwargs)  # type: ignore[arg-type]
    return DB(path, options)
