"""Unit tests for the building blocks: keys, Bloom filter, memtable, batch
codec, block cache."""

from __future__ import annotations

import random
import threading

import pytest

from strata import batch as batchcodec
from strata import bloom
from strata.batch import WriteBatch
from strata.cache import BlockCache
from strata.errors import CorruptionError
from strata.keys import KIND_DELETE, KIND_SET, MAX_SEQ, format_entry, pack_trailer, unpack_trailer
from strata.memtable import Memtable


class TestKeys:
    def test_entry_tuple_order_is_key_ascending_then_newest_first(self) -> None:
        entries = [
            (b"b", -1, KIND_SET, b""),
            (b"a", -5, KIND_SET, b""),
            (b"a", -7, KIND_DELETE, b""),
            (b"", -3, KIND_SET, b""),
            (b"ab", -1, KIND_SET, b""),
        ]
        assert [format_entry(e) for e in sorted(entries)] == [
            "b''#3,SET",
            "b'a'#7,DEL",
            "b'a'#5,SET",
            "b'ab'#1,SET",
            "b'b'#1,SET",
        ]

    def test_seek_positions(self) -> None:
        newer = (b"k", -11, KIND_SET, b"")
        visible = (b"k", -10, KIND_SET, b"")
        older = (b"k", -2, KIND_SET, b"")
        assert newer < (b"k", -10) < visible < older
        assert newer > (b"k",)
        assert (b"j", -1, KIND_SET, b"") < (b"k",)

    def test_trailer_round_trip(self) -> None:
        assert unpack_trailer(pack_trailer(MAX_SEQ, KIND_DELETE)) == (MAX_SEQ, KIND_DELETE)
        assert pack_trailer(MAX_SEQ, KIND_SET) < 2**64


class TestBloom:
    @pytest.mark.parametrize("n", [0, 1, 10, 5000])
    def test_no_false_negatives(self, n: int) -> None:
        keys = [b"key-%d" % i for i in range(n)]
        f = bloom.BloomFilter(bloom.build(keys, 10))
        assert all(f.may_contain(k) for k in keys)

    def test_false_positive_rate_near_one_percent(self) -> None:
        f = bloom.BloomFilter(bloom.build((b"present-%d" % i for i in range(10000)), 10))
        fp = sum(f.may_contain(b"absent-%d" % i) for i in range(50000))
        assert fp / 50000 < 0.02

    def test_undecodable_filter_is_conservative(self) -> None:
        assert bloom.BloomFilter(b"").may_contain(b"x")
        damaged = bytearray(bloom.build([b"a"], 10))
        damaged[-1] = 200  # impossible probe count
        assert bloom.BloomFilter(bytes(damaged)).may_contain(b"anything")

    def test_encoding_is_stable(self) -> None:
        # The hash and probe sequence are part of the on-disk format.
        assert bloom.build([b"strata"], 10).hex() == bloom.build([b"strata"], 10).hex()
        assert len(bloom.build([b"strata"], 10)) == 9  # 64 bits minimum + probe byte


class TestMemtable:
    def test_get_respects_sequence_numbers(self) -> None:
        m = Memtable()
        m.add(1, KIND_SET, b"k", b"v1")
        m.add(2, KIND_SET, b"k", b"v2")
        m.add(3, KIND_DELETE, b"k", b"")
        assert m.get(b"k", 0) is None
        assert m.get(b"k", 1) == (KIND_SET, b"v1")
        assert m.get(b"k", 2) == (KIND_SET, b"v2")
        assert m.get(b"k", 3) == (KIND_DELETE, b"")
        assert m.get(b"missing", 10) is None

    def test_iteration_matches_sorted_entries(self) -> None:
        m = Memtable()
        rng = random.Random(7)
        expected = []
        for seq in range(1, 3001):
            key = b"%04d" % rng.randrange(500)
            m.add(seq, KIND_SET, key, b"v%d" % seq)
            expected.append((key, -seq, KIND_SET, b"v%d" % seq))
            if seq % 997 == 0:  # interleave iteration with writes
                assert list(m.iter_from()) == sorted(expected)
        expected.sort()
        assert list(m.iter_from()) == expected
        start = b"0250"
        assert list(m.iter_from(start)) == [e for e in expected if e[0] >= start]

    def test_iterator_ignores_keys_added_after_creation(self) -> None:
        m = Memtable()
        m.add(1, KIND_SET, b"b", b"")
        it = m.iter_from()
        m.add(2, KIND_SET, b"a", b"")
        assert [e[0] for e in it] == [b"b"]

    def test_concurrent_readers_and_writer(self) -> None:
        m = Memtable()
        stop = threading.Event()
        errors: list[str] = []

        def reader() -> None:
            while not stop.is_set():
                entries = list(m.iter_from())
                if entries != sorted(entries):
                    errors.append("iterator out of order")
                    return

        threads = [threading.Thread(target=reader) for _ in range(3)]
        for t in threads:
            t.start()
        for seq in range(1, 20001):
            m.add(seq, KIND_SET, b"%06d" % ((seq * 7919) % 5000), b"")
        stop.set()
        for t in threads:
            t.join()
        assert not errors
        assert m.count == 20000


class TestBatchCodec:
    def test_round_trip(self) -> None:
        b = WriteBatch().put(b"a", b"1").delete(b"b").put(bytearray(b"c"), memoryview(b"3"))
        seq, ops = batchcodec.decode(b.encode(42))
        assert seq == 42
        assert ops == [(KIND_SET, b"a", b"1"), (KIND_DELETE, b"b", b""), (KIND_SET, b"c", b"3")]
        assert len(b.encode(42)) == b.encoded_size

    def test_rejects_str(self) -> None:
        with pytest.raises(TypeError, match="bytes-like"):
            WriteBatch().put("key", b"v")  # type: ignore[arg-type]

    @pytest.mark.parametrize("cut", [3, 12, 15, 20])
    def test_truncated_batches_are_corrupt(self, cut: int) -> None:
        payload = WriteBatch().put(b"key", b"value").encode(1)
        with pytest.raises(CorruptionError):
            batchcodec.decode(payload[:cut])

    def test_count_mismatch_is_corrupt(self) -> None:
        payload = bytearray(WriteBatch().put(b"k", b"v").encode(1))
        payload[8] = 2  # claim two operations
        with pytest.raises(CorruptionError, match="2 operations"):
            batchcodec.decode(bytes(payload))


class TestBlockCache:
    def test_lru_eviction_by_charge(self) -> None:
        c = BlockCache(capacity=100)
        c.put("a", [], 40)
        c.put("b", [], 40)
        assert c.get("a") == []  # "a" is now most recently used
        c.put("c", [], 40)  # evicts "b"
        assert c.get("b") is None
        assert c.get("a") == [] and c.get("c") == []
        assert c.used == 80

    def test_oversized_items_are_not_cached(self) -> None:
        c = BlockCache(capacity=10)
        c.put("big", [], 11)
        assert c.get("big") is None and c.used == 0
