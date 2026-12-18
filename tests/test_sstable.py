from __future__ import annotations

import bisect
import os
import pathlib
import random

import pytest

from strata.cache import BlockCache
from strata.errors import CorruptionError
from strata.keys import KIND_DELETE, KIND_SET, Entry
from strata.sstable import FOOTER, TableOptions, TableReader, TableWriter


def make_entries(n: int, seed: int = 1) -> list[Entry]:
    """Sorted entries with several versions per key and some tombstones."""
    rng = random.Random(seed)
    entries: list[Entry] = []
    seq = 0
    for i in range(n):
        key = b"key-%06d" % (i * 3)
        for _ in range(rng.choice([1, 1, 1, 2, 3])):
            seq += 1
            if rng.random() < 0.15:
                entries.append((key, -seq, KIND_DELETE, b""))
            else:
                entries.append((key, -seq, KIND_SET, os.urandom(rng.randrange(0, 120))))
    entries.sort()
    return entries


def build(path: pathlib.Path, entries: list[Entry], **opts) -> pathlib.Path:
    w = TableWriter(str(path), TableOptions(**opts))
    for key, nseq, kind, value in entries:
        w.add(key, -nseq, kind, value)
    meta = w.finish()
    assert meta.entries == len(entries)
    assert meta.size == path.stat().st_size
    assert (meta.smallest, -meta.smallest_seq) == entries[0][:2]
    assert (meta.largest, -meta.largest_seq) == entries[-1][:2]
    return path


@pytest.mark.parametrize("compression", ["none", "zlib"])
@pytest.mark.parametrize("block_size", [64, 4096])
def test_scan_round_trip(tmp_path: pathlib.Path, compression: str, block_size: int) -> None:
    entries = make_entries(2000)
    path = build(tmp_path / "t.sst", entries, block_size=block_size, compression=compression)
    r = TableReader(str(path))
    try:
        assert list(r.iter_from()) == entries
        if block_size == 64:
            assert r.num_blocks > 100
        for start in [b"", b"key-000300", b"key-000301", b"key-999999"]:
            want = [e for e in entries if e[0] >= start]
            assert list(r.iter_from(start)) == want
    finally:
        r.close()


def test_get_returns_newest_visible_version(tmp_path: pathlib.Path) -> None:
    entries = make_entries(3000)
    r = TableReader(str(build(tmp_path / "t.sst", entries, block_size=256)), 1, BlockCache(1 << 20))
    try:
        rng = random.Random(3)
        max_seq = max(-e[1] for e in entries)
        for _ in range(3000):
            key = b"key-%06d" % rng.randrange(9100)
            seq = rng.randrange(1, max_seq + 2)
            i = bisect.bisect_left(entries, (key, -seq))
            want = entries[i] if i < len(entries) and entries[i][0] == key else None
            assert r.get(key, seq) == want
        assert r.filter_skips > 0  # absent keys are mostly answered by the filter
    finally:
        r.close()


def test_writer_rejects_out_of_order_keys(tmp_path: pathlib.Path) -> None:
    w = TableWriter(str(tmp_path / "t.sst"))
    w.add(b"b", 5, KIND_SET, b"")
    with pytest.raises(ValueError, match="out of order"):
        w.add(b"a", 6, KIND_SET, b"")
    with pytest.raises(ValueError, match="out of order"):
        w.add(b"b", 6, KIND_SET, b"")  # same key must have a lower seq
    w.abort()
    assert not (tmp_path / "t.sst").exists()


def test_empty_table_is_refused(tmp_path: pathlib.Path) -> None:
    w = TableWriter(str(tmp_path / "t.sst"))
    with pytest.raises(ValueError, match="empty"):
        w.finish()
    assert not (tmp_path / "t.sst").exists()


def test_flipped_bit_in_data_block_is_detected(tmp_path: pathlib.Path) -> None:
    path = build(tmp_path / "t.sst", make_entries(500), block_size=256)
    data = bytearray(path.read_bytes())
    data[100] ^= 0x10
    path.write_bytes(bytes(data))
    r = TableReader(str(path))  # index and filter are intact
    try:
        with pytest.raises(CorruptionError, match="checksum"):
            list(r.iter_from())
    finally:
        r.close()


@pytest.mark.parametrize("where", ["footer", "index", "truncated"])
def test_damaged_metadata_fails_open(tmp_path: pathlib.Path, where: str) -> None:
    path = build(tmp_path / "t.sst", make_entries(200))
    data = bytearray(path.read_bytes())
    if where == "footer":
        data[-1] ^= 0xFF  # magic number
    elif where == "index":
        data[-FOOTER.size - 3] ^= 0xFF  # inside the index block's trailer
    else:
        data = data[: len(data) // 2]
    path.write_bytes(bytes(data))
    with pytest.raises(CorruptionError):
        TableReader(str(path))


def test_zlib_shrinks_compressible_data(tmp_path: pathlib.Path) -> None:
    entries = [(b"key-%06d" % i, -1 - i, KIND_SET, b"x" * 200) for i in range(1000)]
    plain = build(tmp_path / "a.sst", entries).stat().st_size
    packed = build(tmp_path / "b.sst", entries, compression="zlib").stat().st_size
    assert packed < plain / 5
