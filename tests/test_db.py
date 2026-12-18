"""Behavioural tests of the public API."""

from __future__ import annotations

import os

import pytest

import strata


def test_put_get_delete(db: strata.DB) -> None:
    assert db.get(b"k") is None
    db.put(b"k", b"v1")
    assert db.get(b"k") == b"v1"
    db.put(b"k", b"v2")
    assert db.get(b"k") == b"v2"
    db.delete(b"k")
    assert db.get(b"k") is None
    assert db.get(b"k", b"default") == b"default"
    db.delete(b"never-existed")


def test_empty_key_and_value(db: strata.DB) -> None:
    db.put(b"", b"")
    assert db.get(b"") == b""
    db.flush()
    assert db.get(b"") == b""
    assert list(db.scan()) == [(b"", b"")]


def test_mapping_protocol(db: strata.DB) -> None:
    db[b"a"] = b"1"
    assert db[b"a"] == b"1"
    assert b"a" in db and b"b" not in db
    with pytest.raises(KeyError):
        db[b"b"]


def test_large_values_span_blocks(db: strata.DB) -> None:
    big = os.urandom(100_000)
    db.put(b"big", big)
    db.flush()
    assert db.get(b"big") == big


def test_write_batch_is_atomic_and_ordered(db: strata.DB) -> None:
    batch = strata.WriteBatch().put(b"a", b"1").put(b"b", b"2").delete(b"a").put(b"c", b"3")
    db.write(batch)
    assert list(db.scan()) == [(b"b", b"2"), (b"c", b"3")]
    db.write(strata.WriteBatch())  # empty batches are a no-op


def test_scan_bounds_and_prefix(db: strata.DB) -> None:
    for k in [b"a", b"ab", b"abc", b"ac", b"b", b"b\xff", b"c"]:
        db.put(k, k.upper())
    db.flush()
    db.put(b"aa", b"AA")  # one key still in the memtable
    keys = lambda it: [k for k, _ in it]  # noqa: E731
    assert keys(db.scan()) == [b"a", b"aa", b"ab", b"abc", b"ac", b"b", b"b\xff", b"c"]
    assert keys(db.scan(b"ab", b"b")) == [b"ab", b"abc", b"ac"]
    assert keys(db.scan(start=b"b")) == [b"b", b"b\xff", b"c"]
    assert keys(db.scan(end=b"aa")) == [b"a"]
    assert keys(db.scan(prefix=b"ab")) == [b"ab", b"abc"]
    assert keys(db.scan(prefix=b"b")) == [b"b", b"b\xff"]
    assert keys(db.scan(prefix=b"z")) == []
    with pytest.raises(ValueError):
        db.scan(b"a", prefix=b"a")


def test_scan_is_a_consistent_snapshot(db: strata.DB) -> None:
    for i in range(100):
        db.put(b"%03d" % i, b"old")
    it = db.scan()
    first = next(it)
    for i in range(100):
        db.put(b"%03d" % i, b"new")
    db.delete(b"050")
    db.flush()
    db.wait_for_compactions()
    rest = list(it)
    assert [first, *rest] == [(b"%03d" % i, b"old") for i in range(100)]


def test_snapshot_isolation_across_flush_and_compaction(db: strata.DB) -> None:
    for i in range(300):
        db.put(b"key%03d" % i, b"v1")
    with db.snapshot() as snap:
        for i in range(300):
            if i % 3 == 0:
                db.delete(b"key%03d" % i)
            else:
                db.put(b"key%03d" % i, b"v2")
        db.flush()
        db.wait_for_compactions()
        assert db.metrics().compactions > 0
        assert all(snap.get(b"key%03d" % i) == b"v1" for i in range(300))
        assert list(snap.scan()) == [(b"key%03d" % i, b"v1") for i in range(300)]
        assert db.get(b"key000") is None and db.get(b"key001") == b"v2"
    with pytest.raises(strata.ClosedError):
        snap.get(b"key000")


def test_snapshot_pins_versions_until_closed(db: strata.DB) -> None:
    db.put(b"k", b"v1")
    snap = db.snapshot()
    assert db.metrics().snapshots == 1
    db.put(b"k", b"v2")
    snap.close()
    snap.close()  # idempotent
    assert db.metrics().snapshots == 0


def table_entries(db: strata.DB) -> int:
    return sum(f.entries for f in db._current.files())  # type: ignore[union-attr]


def test_compact_discards_deleted_data(db: strata.DB) -> None:
    for i in range(2000):
        db.put(b"key%05d" % i, b"x" * 50)
    for i in range(2000):
        db.delete(b"key%05d" % i)
    # Whether background compaction alone has merged each deletion with the
    # value it hides depends on timing; compact() guarantees it.
    db.compact()
    assert list(db.scan()) == []
    assert table_entries(db) == 0


def test_compact_keeps_only_the_newest_versions(db: strata.DB) -> None:
    for round_ in range(10):
        for i in range(200):
            db.put(b"key%03d" % i, b"round %d" % round_)
    db.compact()
    assert table_entries(db) == 200
    assert dict(db.scan()) == {b"key%03d" % i: b"round 9" for i in range(200)}
    db.compact()  # compacting a compacted database is a no-op
    assert table_entries(db) == 200


def test_compact_preserves_what_open_snapshots_see(db: strata.DB) -> None:
    for i in range(500):
        db.put(b"key%03d" % i, b"old")
    with db.snapshot() as snap:
        for i in range(500):
            if i % 2:
                db.delete(b"key%03d" % i)
            else:
                db.put(b"key%03d" % i, b"new")
        db.compact()
        assert list(snap.scan()) == [(b"key%03d" % i, b"old") for i in range(500)]
    assert list(db.scan()) == [(b"key%03d" % i, b"new") for i in range(0, 500, 2)]
    db.compact()  # with the snapshot gone, old versions and tombstones go too
    assert table_entries(db) == 250


def test_compact_on_empty_and_closed_databases(db_path: str) -> None:
    db = strata.open(db_path)
    db.compact()
    db.close()
    with pytest.raises(strata.ClosedError):
        db.compact()


def test_persistence_across_reopen(db_path: str, tiny: strata.Options) -> None:
    with strata.open(db_path, tiny) as db:
        for i in range(1000):
            db.put(b"key%04d" % i, b"value%d" % i)
        db.delete(b"key0500")
    with strata.open(db_path, tiny) as db:
        assert db.get(b"key0999") == b"value999"
        assert db.get(b"key0500") is None
        assert len(list(db.scan())) == 999
        db.put(b"after", b"reopen")
    with strata.open(db_path, tiny) as db:
        assert db.get(b"after") == b"reopen"


def test_sequence_numbers_continue_after_reopen(db_path: str) -> None:
    with strata.open(db_path) as db:
        db.put(b"k", b"1")
        db.put(b"k", b"2")
        seq = db.metrics().last_seq
    with strata.open(db_path) as db:
        assert db.metrics().last_seq == seq
        db.put(b"k", b"3")
        assert db.get(b"k") == b"3"


def test_second_open_is_refused(db: strata.DB) -> None:
    with pytest.raises(strata.LockError):
        strata.open(db.path)


def test_closed_database_rejects_operations(db_path: str) -> None:
    db = strata.open(db_path)
    db.close()
    db.close()  # idempotent
    with pytest.raises(strata.ClosedError):
        db.put(b"k", b"v")
    with pytest.raises(strata.ClosedError):
        db.get(b"k")
    with pytest.raises(strata.ClosedError):
        db.scan()


def test_iterator_outliving_close_is_harmless(db_path: str, tiny: strata.Options) -> None:
    db = strata.open(db_path, tiny)
    for i in range(500):
        db.put(b"%04d" % i, b"v")
    db.flush()
    it = db.scan()
    db.close()
    assert len(list(it)) == 500  # pinned tables stay readable
    with strata.open(db_path, tiny) as db2:
        assert len(list(db2.scan())) == 500


def test_options_validation() -> None:
    with pytest.raises(ValueError):
        strata.Options(memtable_size=0)
    with pytest.raises(ValueError):
        strata.Options(compression="lz4")
    with pytest.raises(ValueError):
        strata.Options(l0_compaction_trigger=10, l0_slowdown_writes_trigger=5)


def test_open_with_keyword_options(db_path: str) -> None:
    with strata.open(db_path, compression="zlib", block_size=1024) as db:
        assert db.options.compression == "zlib"
        db.put(b"k", b"v" * 1000)
        db.flush()
        assert db.get(b"k") == b"v" * 1000


def test_metrics_report_compaction_activity(db: strata.DB) -> None:
    for i in range(3000):
        db.put(b"key%05d" % (i * 7 % 3000), os.urandom(40))
    db.wait_for_compactions()
    m = db.metrics()
    assert m.flushes > 0 and m.compactions > 0
    assert m.write_amplification > 1
    assert "write amplification" in str(m)
    assert sum(lv.files for lv in m.levels[1:]) > 0
