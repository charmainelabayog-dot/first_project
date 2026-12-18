"""Crash recovery and corruption handling.

A real crash is simulated by copying the database directory while the
database is open (as a power cut would leave it), or by damaging files.
"""

from __future__ import annotations

import os
import pathlib
import shutil

import pytest

import strata
from helpers import assert_tables_match_manifest
from strata.errors import CorruptionError
from strata.manifest import read_manifest
from strata.wal import WalWriter


def log_files(path: str) -> list[pathlib.Path]:
    return sorted(pathlib.Path(path).glob("*.log"))


def crash_copy(db: strata.DB, dest: str) -> str:
    """Copy an open database's directory, as a crash would leave it."""
    shutil.copytree(db.path, dest, ignore=shutil.ignore_patterns("LOCK"))
    return dest


def test_unflushed_writes_survive_a_crash(db_path: str, tmp_path: pathlib.Path) -> None:
    db = strata.open(db_path)  # large memtable: nothing gets flushed
    for i in range(500):
        db.put(b"key%03d" % i, b"v%d" % i)
    crashed = crash_copy(db, str(tmp_path / "crashed"))
    db.close()
    assert not list(pathlib.Path(crashed).glob("*.sst"))
    with strata.open(crashed) as db2:
        assert len(list(db2.scan())) == 500
        assert db2.get(b"key499") == b"v499"
        # Recovery flushes the replayed log into a table and starts a new log.
        assert len(list(pathlib.Path(crashed).glob("*.sst"))) == 1
        assert len(log_files(crashed)) == 1


def test_torn_log_tail_recovers_a_prefix_of_batches(db_path: str, tmp_path: pathlib.Path) -> None:
    """Cutting the log at any byte must recover exactly the batches that were
    completely written: whole batches, in order, never part of one."""
    db = strata.open(db_path)
    for i in range(20):
        db.write(strata.WriteBatch().put(b"a%02d" % i, b"x" * 30).put(b"b%02d" % i, b"y" * 30))
    original = crash_copy(db, str(tmp_path / "orig"))
    db.close()
    (log,) = log_files(original)
    data = log.read_bytes()
    for cut in range(0, len(data), 7):
        trial = str(tmp_path / f"cut{cut}")
        shutil.copytree(original, trial)
        (pathlib.Path(trial) / log.name).write_bytes(data[:cut])
        with strata.open(trial) as d:
            keys = [k for k, _ in d.scan()]
        n = len([k for k in keys if k.startswith(b"a")])
        expected = sorted([b"a%02d" % i for i in range(n)] + [b"b%02d" % i for i in range(n)])
        assert keys == expected, f"cut at {cut}"
        shutil.rmtree(trial)


def test_corrupt_log_record_refuses_to_open(db_path: str, tmp_path: pathlib.Path) -> None:
    db = strata.open(db_path)
    for i in range(50):
        db.put(b"k%02d" % i, b"v" * 20)
    crashed = crash_copy(db, str(tmp_path / "crashed"))
    db.close()
    (log,) = log_files(crashed)
    data = bytearray(log.read_bytes())
    data[100] ^= 0xFF  # corruption in the middle, followed by valid records
    log.write_bytes(bytes(data))
    with pytest.raises(CorruptionError, match="checksum"):
        strata.open(crashed)


def test_orphaned_tables_are_removed(db_path: str, tiny: strata.Options) -> None:
    with strata.open(db_path, tiny) as db:
        for i in range(500):
            db.put(b"%04d" % i, b"v" * 30)
        db.flush()
    # Leftovers of a crash during compaction: a table and a manifest temp file
    # that the manifest does not reference.
    orphan = pathlib.Path(db_path) / "999999.sst"
    orphan.write_bytes(b"partial table")
    (pathlib.Path(db_path) / "MANIFEST.tmp").write_bytes(b"{")
    with strata.open(db_path, tiny) as db:
        assert len(list(db.scan())) == 500
    assert not orphan.exists()
    assert not (pathlib.Path(db_path) / "MANIFEST.tmp").exists()


def test_new_file_numbers_never_reuse_existing_files(db_path: str, tiny: strata.Options) -> None:
    with strata.open(db_path, tiny) as db:
        db.put(b"k", b"v")
    # A log written after the last manifest update (numbered past next_file).
    stray = pathlib.Path(db_path) / "000500.log"
    w = WalWriter(str(stray))
    w.append(strata.WriteBatch().put(b"late", b"write").encode(10_000))
    w.close()
    with strata.open(db_path, tiny) as db:
        assert db.get(b"late") == b"write"
        assert db.metrics().last_seq == 10_000
        db.put(b"next", b"one")
        nums = [int(p.stem) for p in pathlib.Path(db_path).glob("*.log")]
        assert min(nums) > 500


def test_missing_table_is_reported(db_path: str, tiny: strata.Options) -> None:
    with strata.open(db_path, tiny) as db:
        for i in range(200):
            db.put(b"%04d" % i, b"v" * 30)
        db.flush()
    manifest = read_manifest(db_path)
    assert manifest is not None
    live = next(t for level in manifest.levels for t in level)
    (pathlib.Path(db_path) / f"{live.num:06d}.sst").unlink()
    with pytest.raises(FileNotFoundError):
        strata.open(db_path, tiny)


def test_damaged_manifest_is_reported(db_path: str) -> None:
    with strata.open(db_path) as db:
        db.put(b"k", b"v")
        db.flush()
    manifest = pathlib.Path(db_path) / "MANIFEST"
    manifest.write_text('{"format_version": 1, "levels": ')
    with pytest.raises(CorruptionError, match="manifest"):
        strata.open(db_path)


def test_failed_open_releases_the_lock(db_path: str) -> None:
    os.makedirs(db_path)
    (pathlib.Path(db_path) / "MANIFEST").write_text("not json")
    with pytest.raises(CorruptionError):
        strata.open(db_path)
    os.remove(os.path.join(db_path, "MANIFEST"))
    with strata.open(db_path) as db:  # the lock was released
        db.put(b"k", b"v")


def test_close_during_compaction_leaves_no_obsolete_tables(
    tmp_path: pathlib.Path, tiny: strata.Options
) -> None:
    # Closing right after a flush usually lands while a compaction is still
    # running; the tables that compaction replaces must still be deleted.
    for trial in range(15):
        path = str(tmp_path / f"db{trial}")
        with strata.open(path, tiny) as db:
            for i in range(300):
                db.put(b"%04d" % i, b"v" * 30)
            db.flush()
        assert_tables_match_manifest(path)
