# Strata design

This document describes how Strata stores data, why it is built the way it
is, and which guarantees it gives. It assumes you know what an LSM tree is at
the level of the original LevelDB implementation notes; the code is the
reference for details.

## Contents

1. [Goals and non-goals](#goals-and-non-goals)
2. [Data model](#data-model)
3. [Write path](#write-path)
4. [Read path](#read-path)
5. [Compaction](#compaction)
6. [Recovery](#recovery)
7. [Concurrency](#concurrency)
8. [File formats](#file-formats)
9. [Guarantees](#guarantees)
10. [Python-specific decisions](#python-specific-decisions)
11. [Known limitations](#known-limitations)

## Goals and non-goals

**Goals.** A correct, crash-safe, ordered key-value store whose structure
matches production LSM engines (LevelDB, RocksDB, Pebble), written so each
component can be read, tested and replaced on its own. Correctness is
established by tests that compare the engine against a model, not by
inspection.

**Non-goals (for now).** Competing with C/C++/Rust engines on raw throughput;
multi-process access; transactions beyond atomic batches and snapshots.

## Data model

Keys and values are arbitrary byte strings. Every write gets a unique,
increasing 56-bit **sequence number**. A write of `key` creates a new
**version**; a delete creates a **tombstone** version. Nothing is updated in
place.

Internally every version is an **entry**, the tuple
`(key, -seq, kind, value)`. Negating the sequence number makes Python's tuple
ordering equal to the engine's key order: user key ascending, and for one key
the newest version first. This lets `sorted`, `bisect` and `heapq.merge`
(all written in C) work on entries directly.

A reader at **snapshot** `s` sees, for each key, the newest version with
`seq <= s`, unless that version is a tombstone.

## Write path

```
 put/delete/write(batch)
        │
        ▼
 ┌────────────────┐  1. assign seq = last_seq + 1 .. + n        (under _mu)
 │  write lock    │  2. append the batch to the WAL as one record (no lock)
 └────────────────┘  3. insert the versions into the memtable    (no lock)
        │            4. publish last_seq += n                      (under _mu)
        ▼
 memtable full? ──► freeze it (immutable), start a new memtable and a new WAL,
                    wake the background thread
```

* Writers are serialized by `_write_lock`, so WAL order equals sequence
  order.
* `last_seq` is published only after the whole batch is in the memtable.
  Readers take `last_seq` as their snapshot, so a half-applied batch is never
  visible.
* With `sync=True` the WAL is `fsync`ed before the write returns.

**Back-pressure.** When level 0 reaches `l0_slowdown_writes_trigger` tables,
each write sleeps 1 ms once, which spreads the delay across many writes. When
`max_immutable_memtables` frozen memtables are waiting, or level 0 reaches
`l0_stop_writes_trigger`, writers block until background work catches up.
The `write_stalls` and `write_slowdowns` metrics count both.

## Read path

A point lookup checks, stopping at the first hit:

1. the active memtable (a dict lookup),
2. the immutable memtables, newest first,
3. every level-0 table whose key range covers the key, keeping the
   newest version found, since level-0 tables overlap,
4. for each level 1..6, the single table whose range covers the key (by
   binary search over the tables' largest keys).

Inside a table: the Bloom filter is checked first (about 1% false positives at
10 bits per key). Then a binary search of the in-memory index picks the one
data block that can contain the key, and a binary search of that decoded
block finds the entry. Decoded blocks are kept in an LRU **block cache**.

A **scan** merges ordered streams from every memtable, every level-0 table
and one lazy concatenation per deeper level with `heapq.merge`. It then
collapses the merged stream to the newest visible version of each key,
dropping tombstones. A scan pins the version it started on, so it sees a
consistent snapshot even while compactions replace the files underneath.

## Compaction

Leveled compaction, as in LevelDB:

* Level 0 holds tables flushed from memtables. Their ranges may overlap.
* Levels 1–6 are sorted runs. Tables in a level never overlap, **not even on
  a single user key**: compaction only cuts output tables between different
  user keys. That makes "which table holds key k in level n" a single binary
  search, and it avoids the boundary-key bugs LevelDB had to patch later.
* The data in a shallower level is always newer than the data for the same
  key in a deeper level.

**Scoring.** Level 0 scores `tables / l0_compaction_trigger`. Level n ≥ 1
scores `bytes / (level_base_size × multiplier^(n-1))`. The highest score ≥ 1
compacts.

**Picking inputs.** A level-0 compaction takes every level-0 table plus the
overlapping level-1 tables. A level-n compaction takes one table, chosen
round-robin through the key space with a per-level compact pointer
(persisted in the manifest), plus the overlapping level-(n+1) tables. A
single input with no overlap is *moved* down a level without rewriting
(a trivial move).

**Dropping data.** With `S` the oldest live snapshot (or `last_seq` if there
is none), compaction walks the merged inputs and drops an entry when:

1. a newer version of the same key has already been seen with `seq <= S`.
   Every reader sees that newer version, so this one is invisible; or
2. it is a tombstone with `seq <= S` and no level below the output level
   contains the key. Nothing remains for the tombstone to hide.

Rule 2 uses `BaseLevelChecker`, which takes advantage of the increasing key
order to answer in amortized O(1) per key.

**Manual compaction.** Automatic compaction only runs when a level outgrows
its budget, so whether a deletion has met the value it hides depends on how
flushes and compactions happened to interleave. After bulk deletes the dead
data can stay on disk indefinitely. `DB.compact()` flushes the memtable, then
merges levels top down into the deepest level `D` that holds data, one level
per step on the background thread, so pending flushes still go first. The
last step merges level `D-1` together with *every* table of `D`, not only the
overlapping ones, so `D` is rewritten even when nothing lies above it. That
step discards versions left there earlier, for example while a snapshot was
open. A manual compaction never uses trivial moves, since moving a table down
unchanged would carry its dead entries along.

## Recovery

`DB(path)` does the following:

1. Takes an exclusive `flock` on `LOCK`, so a second process (or a second
   `DB` in this process) gets `LockError`.
2. Reads `MANIFEST` (or starts empty) and opens every table it lists. A
   listed table that is missing or fails validation aborts the open.
3. Sets `next_file` past every numbered file in the directory. A log
   created after the last manifest write must never be reused.
4. Replays every WAL numbered ≥ the manifest's `log_num`, in order, into a
   fresh memtable. Each record is one batch. A batch is decoded and
   validated completely before any of it is applied.
5. Creates a new WAL, writes the replayed memtable to a level-0 table, and
   writes a new manifest whose `log_num` is the new WAL.
6. Deletes the old WALs, unlisted tables (left by a crash mid-flush or
   mid-compaction) and `*.tmp` files.

A crash at any point in steps 5–6 leaves either the old manifest (the WALs
are replayed again and the orphaned table is removed) or the new one (the
table is live and the old WALs are deleted next time). Both are consistent.

**Torn writes.** A crash can leave the end of a WAL half-written. Replay
treats these as the end of the log: a truncated header, a record running
past end of file, a bad checksum on the *final* record, or a zero-filled
tail. A checksum failure *followed by more data* is real corruption and
raises `CorruptionError`, because skipping it could silently drop
acknowledged writes. `tests/test_recovery.py` cuts a log at every 7th byte
and checks that exactly a prefix of whole batches survives.

## Concurrency

| Lock | Protects | Held during I/O? |
|---|---|---|
| `_write_lock` | write ordering | yes (WAL append, memtable insert) |
| `_mu` (+ `_cond`) | all DB state: memtables, versions, sequence numbers, snapshots, stats | no: released around table builds, manifest writes, compaction |
| `Memtable._lock` | the memtable's lazily sorted key list | no |
| `BlockCache._lock` | the cache | no |

Lock order is `_write_lock` → `_mu`. The cache lock is never acquired while
holding `_mu`.

One **background thread** runs all flushes and compactions, flushes first.
It is the only code (besides recovery, before it starts) that installs new
versions, so manifest writes never race.

**Versions and file lifetime.** A `Version` is an immutable list of tables
per level, with a reference count. Readers pin the current version, and every
table counts the versions that list it. When a version's count reaches zero,
its tables are unpinned. A table that reaches zero is closed and deleted,
unless the current version still lists it. That happens only when the current
version itself is released at close, and its tables are live data. Tables
replaced by a compaction that finishes while the database is closing are
still deleted, so a closed database directory holds exactly the tables its
manifest lists.

**Releases from finalizers.** `ScanIterator` and `Snapshot` release
themselves in `__del__`, which CPython may run at any allocation, including
while the same thread holds `_mu`. Blocking there would deadlock. So these
releases go into a lock-free `deque` and are applied only if `_mu` can be
taken without waiting. Any later holder of `_mu` (every read, the background
thread's periodic wakeup, close) applies whatever is queued. A delayed
release only delays deleting obsolete files.

## File formats

All integers are little-endian unless noted.

**WAL record** (`NNNNNN.log`):

```
crc32 (u32) | length (u32) | payload
```

The CRC covers `length` and `payload`. The payload is one encoded batch.

**Batch**:

```
seq (u64) | count (u32) | op*
op: kind (u8: 0=delete, 1=set) | key_len (u32) | value_len (u32) | key | value
```

**Table** (`NNNNNN.sst`):

```
[data block]* [filter block] [index block] [footer]
block   = payload | type (u8: 0=none, 1=zlib) | crc32(payload ‖ type) (u32)
payload = entry* | count (u32)
entry   = key_len (u32) | value_len (u32) | trailer (u64 = seq << 8 | kind) | key | value
footer  = filter_off, filter_len, index_off, index_len (u64 each)
          | format_version (u32) | reserved (u32) | magic (u64 "STRATA01")
```

Index entries hold the *last* key of each data block, with `offset, length`
(two u64s) as the value. A data block is compressed only if that saves more
than 12.5%. The filter block is a Bloom filter over the distinct user keys
(`k` probes over a 128-bit BLAKE2b digest, then the probe count as a final
byte).

**Manifest** (`MANIFEST`): a JSON document listing, per level, every table's
number, size, entry count, key range (hex) and sequence range, plus
`next_file`, `last_seq`, `log_num` and the compact pointers. It is replaced
atomically: temp file, `fsync`, `rename`, `fsync` of the directory.

## Guarantees

* **Atomicity.** A batch is applied entirely or not at all, both to
  concurrent readers and across crashes.
* **Durability.** A write with `sync=True` survives power loss once
  acknowledged. A write with `sync=False` (the default, as in LevelDB and
  RocksDB) survives a *process* crash, because it is in the OS page cache,
  but may be lost on power loss.
* **Isolation.** Reads, scans and snapshots see a consistent point in
  time. They never observe part of a batch or a mix of before and after a
  compaction.
* **Integrity.** Every WAL record and table block carries a CRC.
  Corruption raises `CorruptionError` instead of returning wrong data. A
  damaged Bloom filter degrades to "maybe present" rather than hiding data.
* **Failure handling.** If a background flush or compaction fails (disk
  full, I/O error), further writes raise `BackgroundError` until the database
  is reopened. Reads keep working. This matches LevelDB's "sticky" background
  error.

## Python-specific decisions

* **The memtable is a dict plus a lazily sorted key list, not a skiplist.**
  A pure-Python skiplist pays an interpreted function call per node visited.
  Instead, point lookups are one dict lookup. Ordered iteration merges new
  keys into the sorted list on demand, and Timsort merges a sorted list with a
  short sorted tail in linear time. Iterators capture the key list when they
  are created. Keys added later are newer than any snapshot that iterator
  can read, so skipping them is correct.
* **No prefix compression in blocks.** Decoding speed matters more than
  bytes on disk in Python, and optional zlib compression (in C) recovers the
  space where it matters.
* **Blocks are cached decoded**, since decoding costs more than the read.
* **The GIL.** Background work runs in a thread, so flushes and compactions
  share the GIL with readers and writers. Under CPU-bound reader threads,
  writers suffer CPython's *convoy effect*. Each WAL `write()` releases the
  GIL, and getting it back means waiting out a 5 ms switch interval. A writer
  that does 600 batches in 0.08 s alone needed 13 s next to two spinning
  readers. Fixes are on the roadmap: group commit (fewer syscalls per write),
  and free-threaded CPython.

## Known limitations

* Forward iteration only; no reverse scans yet.
* The manifest is rewritten whole on every change, O(tables) per flush or
  compaction. Fine for thousands of tables, not for millions.
* No range deletions, TTLs, column families or merge operators.
* One background thread, so a long compaction delays flushes. Writes stall
  rather than fail when that happens.
* The block cache and Bloom filters are per database. There is no global
  memory budget.
