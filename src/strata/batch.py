"""Atomic write batches and their log encoding.

Encoding (little-endian)::

    header: seq (u64) | count (u32)
    op:     kind (u8) | key_len (u32) | value_len (u32) | key | value

Operation ``i`` of a batch gets sequence number ``seq + i``.
"""

from __future__ import annotations

import struct
from collections.abc import Iterator

from strata.errors import CorruptionError
from strata.keys import KIND_DELETE, KIND_SET, MAX_SEQ

_HEADER = struct.Struct("<QI")
_OP = struct.Struct("<BII")

Op = tuple[int, bytes, bytes]  # (kind, key, value)


def to_bytes(obj: object, what: str) -> bytes:
    """Accept any bytes-like object; copy mutable ones so later changes by
    the caller cannot alter stored data."""
    if isinstance(obj, bytes):
        return obj
    if isinstance(obj, (bytearray, memoryview)):
        return bytes(obj)
    raise TypeError(f"{what} must be bytes-like, not {type(obj).__name__}")


class WriteBatch:
    """A group of puts and deletes applied atomically by :meth:`DB.write`.

    Batches are also atomic across crashes: after recovery either every
    operation in a batch is present or none is. Later operations on the same
    key win.
    """

    __slots__ = ("_ops", "_size")

    def __init__(self) -> None:
        self._ops: list[Op] = []
        self._size = 0

    def put(self, key: bytes, value: bytes) -> WriteBatch:
        key, value = to_bytes(key, "key"), to_bytes(value, "value")
        self._ops.append((KIND_SET, key, value))
        self._size += _OP.size + len(key) + len(value)
        return self

    def delete(self, key: bytes) -> WriteBatch:
        key = to_bytes(key, "key")
        self._ops.append((KIND_DELETE, key, b""))
        self._size += _OP.size + len(key)
        return self

    def clear(self) -> None:
        self._ops.clear()
        self._size = 0

    def __len__(self) -> int:
        return len(self._ops)

    def __iter__(self) -> Iterator[Op]:
        return iter(self._ops)

    @property
    def encoded_size(self) -> int:
        return _HEADER.size + self._size

    def encode(self, seq: int) -> bytes:
        parts = [_HEADER.pack(seq, len(self._ops))]
        for kind, key, value in self._ops:
            parts.append(_OP.pack(kind, len(key), len(value)))
            parts.append(key)
            parts.append(value)
        return b"".join(parts)


def decode(payload: bytes) -> tuple[int, list[Op]]:
    """Decode and fully validate a batch, returning ``(seq, ops)``."""
    if len(payload) < _HEADER.size:
        raise CorruptionError("batch shorter than its header")
    seq, count = _HEADER.unpack_from(payload)
    ops: list[Op] = []
    off = _HEADER.size
    while off < len(payload):
        if len(payload) - off < _OP.size:
            raise CorruptionError("truncated batch operation")
        kind, klen, vlen = _OP.unpack_from(payload, off)
        off += _OP.size
        if kind not in (KIND_SET, KIND_DELETE):
            raise CorruptionError(f"unknown operation kind {kind} in batch")
        end = off + klen + vlen
        if end > len(payload):
            raise CorruptionError("batch operation runs past the end of the batch")
        ops.append((kind, payload[off : off + klen], payload[off + klen : end]))
        off = end
    if len(ops) != count:
        raise CorruptionError(f"batch header says {count} operations, found {len(ops)}")
    if count and seq + count - 1 > MAX_SEQ:
        raise CorruptionError("batch sequence number out of range")
    return seq, ops
