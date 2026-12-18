"""Sorted string tables: immutable on-disk runs of entries.

File layout::

    [data block 0] ... [data block N-1] [filter block] [index block] [footer]

Every block is followed by a 5-byte trailer: a compression type (0 = none,
1 = zlib) and a CRC32 of the stored bytes plus the type byte.

Data and index blocks share one encoding: a run of entries followed by the
entry count (u32)::

    key_len (u32) | value_len (u32) | trailer (u64: seq << 8 | kind) | key | value

There is no prefix compression: in Python, decoding cost matters more than
bytes on disk, and blocks compress well with zlib when space matters. Each
index entry holds the last key of a data block with the block's offset and
length as its value, so the first index entry at or after a target names the
only block that can contain the target. The filter block is a Bloom filter
over every distinct user key in the table.

The 48-byte footer holds the filter and index handles (offset, length as
u64s), the format version (u32), a reserved u32 and a magic number (u64).
"""

from __future__ import annotations

import contextlib
import itertools
import os
import struct
import zlib
from bisect import bisect_left
from collections.abc import Iterator
from dataclasses import dataclass

from strata import bloom
from strata.cache import BlockCache
from strata.errors import CorruptionError
from strata.fileio import O_BINARY, pread
from strata.keys import KIND_SET, Entry

ENTRY_HEADER = struct.Struct("<IIQ")
COUNT = struct.Struct("<I")
BLOCK_TRAILER = struct.Struct("<BI")
HANDLE = struct.Struct("<QQ")
FOOTER = struct.Struct("<QQQQIIQ")
MAGIC = 0x5354524154413031  # "STRATA01"
FORMAT_VERSION = 1

COMPRESSION_NONE = 0
COMPRESSION_ZLIB = 1
_COMPRESSION = {"none": COMPRESSION_NONE, "zlib": COMPRESSION_ZLIB}


@dataclass(frozen=True)
class TableOptions:
    block_size: int = 4096
    bloom_bits_per_key: int = 10
    compression: str = "none"


@dataclass(frozen=True)
class TableMeta:
    """Summary of a finished table, recorded in the manifest."""

    size: int
    entries: int
    smallest: bytes
    smallest_seq: int
    largest: bytes
    largest_seq: int
    min_seq: int
    max_seq: int


def _block_crc(stored: bytes, typ: int) -> int:
    return zlib.crc32(bytes((typ,)), zlib.crc32(stored))


def decode_block(data: bytes, name: str = "") -> list[Entry]:
    """Decode a data or index block into entries."""
    if len(data) < COUNT.size:
        raise CorruptionError(f"{name}: block too short")
    end = len(data) - COUNT.size
    (count,) = COUNT.unpack_from(data, end)
    out: list[Entry] = []
    unpack = ENTRY_HEADER.unpack_from
    hsize = ENTRY_HEADER.size
    off = 0
    while off < end:
        if end - off < hsize:
            raise CorruptionError(f"{name}: truncated entry header at offset {off}")
        klen, vlen, trailer = unpack(data, off)
        off += hsize
        kend = off + klen
        vend = kend + vlen
        if vend > end:
            raise CorruptionError(f"{name}: entry at offset {off} runs past the block")
        kind = trailer & 0xFF
        if kind > KIND_SET:
            raise CorruptionError(f"{name}: unknown entry kind {kind}")
        out.append((data[off:kend], -(trailer >> 8), kind, data[kend:vend]))
        off = vend
    if len(out) != count:
        raise CorruptionError(f"{name}: block declares {count} entries, found {len(out)}")
    return out


class TableWriter:
    """Writes entries, added in strictly increasing internal key order, to a
    new table. Must end with :meth:`finish` or :meth:`abort`."""

    def __init__(self, path: str, options: TableOptions | None = None) -> None:
        self.path = path
        self._opts = options or TableOptions()
        try:
            self._compression = _COMPRESSION[self._opts.compression]
        except KeyError:
            raise ValueError(f"unknown compression {self._opts.compression!r}") from None
        self._f = open(path, "xb")  # noqa: SIM115 - closed in finish/abort
        self._offset = 0
        self._block: list[bytes] = []
        self._block_bytes = 0
        self._block_entries = 0
        self._index: list[bytes] = []
        self._index_entries = 0
        self._filter_keys: list[bytes] = []
        self._last: tuple[bytes, int] | None = None
        self._last_kind = 0
        self._entries = 0
        self._smallest: tuple[bytes, int] | None = None
        self._min_seq = 0
        self._max_seq = 0
        self._done = False

    def add(self, key: bytes, seq: int, kind: int, value: bytes) -> None:
        pos = (key, -seq)
        last = self._last
        if last is not None and pos <= last:
            raise ValueError(f"entries out of order: {key!r}#{seq} after {last[0]!r}#{-last[1]}")
        if last is None or key != last[0]:
            self._filter_keys.append(key)  # versions of a key are adjacent
        if last is None:
            self._smallest = (key, seq)
            self._min_seq = self._max_seq = seq
        else:
            self._min_seq = min(self._min_seq, seq)
            self._max_seq = max(self._max_seq, seq)
        self._block.append(ENTRY_HEADER.pack(len(key), len(value), seq << 8 | kind))
        self._block.append(key)
        self._block.append(value)
        self._block_bytes += ENTRY_HEADER.size + len(key) + len(value)
        self._block_entries += 1
        self._last = pos
        self._last_kind = kind
        self._entries += 1
        if self._block_bytes >= self._opts.block_size:
            self._flush_block()

    def estimated_size(self) -> int:
        return self._offset + self._block_bytes

    def _flush_block(self) -> None:
        if not self._block_entries:
            return
        self._block.append(COUNT.pack(self._block_entries))
        offset, length = self._write_block(b"".join(self._block), self._compression)
        assert self._last is not None
        key, nseq = self._last
        handle = HANDLE.pack(offset, length)
        self._index.append(ENTRY_HEADER.pack(len(key), len(handle), -nseq << 8 | self._last_kind))
        self._index.append(key)
        self._index.append(handle)
        self._index_entries += 1
        self._block.clear()
        self._block_bytes = 0
        self._block_entries = 0

    def _write_block(self, payload: bytes, compression: int) -> tuple[int, int]:
        typ = COMPRESSION_NONE
        if compression == COMPRESSION_ZLIB:
            packed = zlib.compress(payload, 1)
            if len(packed) < len(payload) - len(payload) // 8:  # keep only if >12.5% smaller
                payload, typ = packed, COMPRESSION_ZLIB
        self._f.write(payload)
        self._f.write(BLOCK_TRAILER.pack(typ, _block_crc(payload, typ)))
        offset = self._offset
        self._offset += len(payload) + BLOCK_TRAILER.size
        return offset, len(payload)

    def finish(self) -> TableMeta:
        """Write the filter, index and footer, then sync and close the file.
        The partial file is removed on failure."""
        if self._done:
            raise ValueError("table writer already finished")
        try:
            if not self._entries:
                raise ValueError("refusing to write an empty table")
            self._flush_block()
            filt = bloom.build(self._filter_keys, self._opts.bloom_bits_per_key)
            foff, flen = self._write_block(filt, COMPRESSION_NONE)
            self._index.append(COUNT.pack(self._index_entries))
            ioff, ilen = self._write_block(b"".join(self._index), COMPRESSION_NONE)
            self._f.write(FOOTER.pack(foff, flen, ioff, ilen, FORMAT_VERSION, 0, MAGIC))
            self._offset += FOOTER.size
            self._f.flush()
            os.fsync(self._f.fileno())
            self._f.close()
            self._done = True
        except BaseException:
            self.abort()
            raise
        assert self._smallest is not None and self._last is not None
        return TableMeta(
            size=self._offset,
            entries=self._entries,
            smallest=self._smallest[0],
            smallest_seq=self._smallest[1],
            largest=self._last[0],
            largest_seq=-self._last[1],
            min_seq=self._min_seq,
            max_seq=self._max_seq,
        )

    def abort(self) -> None:
        """Discard the table. Safe to call more than once."""
        if self._done:
            return
        self._done = True
        self._f.close()
        with contextlib.suppress(OSError):
            os.remove(self.path)


class TableReader:
    """Serves lookups and scans over one table.

    The index and filter are held in memory; data blocks are read with
    positional reads and optionally cached decoded, so a reader is safe to
    use from many threads at once.
    """

    def __init__(self, path: str, file_num: int = 0, cache: BlockCache | None = None) -> None:
        self.path = path
        self.file_num = file_num
        self._cache = cache
        self._name = os.path.basename(path)
        self._fd: int | None = os.open(path, os.O_RDONLY | O_BINARY)
        self.filter_skips = 0  # lookups answered by the Bloom filter alone
        try:
            size = os.fstat(self._fd).st_size
            if size < FOOTER.size:
                raise CorruptionError(f"{self._name}: file too short to be a table")
            foff, flen, ioff, ilen, version, _, magic = FOOTER.unpack(
                pread(self._fd, FOOTER.size, size - FOOTER.size)
            )
            if magic != MAGIC:
                raise CorruptionError(f"{self._name}: bad magic number")
            if version != FORMAT_VERSION:
                raise CorruptionError(f"{self._name}: unsupported table format version {version}")
            self._data_end = size - FOOTER.size
            index = decode_block(self._read_block(ioff, ilen), self._name)
            self._index_keys = [(e[0], e[1]) for e in index]
            self._handles: list[tuple[int, int]] = []
            for e in index:
                if len(e[3]) != HANDLE.size:
                    raise CorruptionError(f"{self._name}: bad block handle in index")
                self._handles.append(HANDLE.unpack(e[3]))
            self._filter = bloom.BloomFilter(self._read_block(foff, flen))
        except BaseException:
            self.close()
            raise

    @property
    def num_blocks(self) -> int:
        return len(self._handles)

    def _read_block(self, offset: int, length: int) -> bytes:
        if offset < 0 or offset + length + BLOCK_TRAILER.size > self._data_end:
            raise CorruptionError(f"{self._name}: block handle out of range")
        assert self._fd is not None
        raw = pread(self._fd, length + BLOCK_TRAILER.size, offset)
        if len(raw) != length + BLOCK_TRAILER.size:
            raise CorruptionError(f"{self._name}: short read at offset {offset}")
        stored = raw[:length]
        typ, crc = BLOCK_TRAILER.unpack_from(raw, length)
        if _block_crc(stored, typ) != crc:
            raise CorruptionError(f"{self._name}: checksum mismatch in block at offset {offset}")
        if typ == COMPRESSION_NONE:
            return stored
        if typ == COMPRESSION_ZLIB:
            try:
                return zlib.decompress(stored)
            except zlib.error as e:
                raise CorruptionError(f"{self._name}: {e}") from e
        raise CorruptionError(f"{self._name}: unknown compression type {typ}")

    def _block(self, i: int, fill_cache: bool) -> list[Entry]:
        cache = self._cache
        if cache is not None:
            hit = cache.get((self.file_num, i))
            if hit is not None:
                return hit
        offset, length = self._handles[i]
        entries = decode_block(self._read_block(offset, length), self._name)
        if cache is not None and fill_cache:
            cache.put((self.file_num, i), entries, BlockCache.charge(length, entries))
        return entries

    def get(self, key: bytes, seq: int) -> Entry | None:
        """Return the newest version of ``key`` with sequence number
        ``<= seq``, or None."""
        if not self._filter.may_contain(key):
            self.filter_skips += 1
            return None
        target = (key, -seq)
        b = bisect_left(self._index_keys, target)
        if b == len(self._index_keys):
            return None
        entries = self._block(b, True)
        i = bisect_left(entries, target)
        if i < len(entries) and entries[i][0] == key:
            return entries[i]
        return None

    def iter_from(self, start: bytes | None = None, fill_cache: bool = True) -> Iterator[Entry]:
        """Yield entries in order, beginning at the first version of the
        first key ``>= start``."""
        if start is None:
            first, pos = 0, None
        else:
            pos = (start,)
            first = bisect_left(self._index_keys, pos)
        for b in range(first, len(self._handles)):
            entries = self._block(b, fill_cache)
            if pos is not None and b == first:
                yield from itertools.islice(entries, bisect_left(entries, pos), None)
            else:
                yield from entries

    def close(self) -> None:
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None
