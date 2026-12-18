"""Bloom filters stored in sstables.

Encoding: a bit array followed by one byte holding the probe count ``k``.
Probes use Kirsch-Mitzenmacher double hashing over a single 128-bit BLAKE2b
digest, so each key is hashed once. The hash and probe sequence are part of
the on-disk format and must never change.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Iterable

MAX_PROBES = 30
_MASK64 = (1 << 64) - 1


def _hash_pair(key: bytes) -> tuple[int, int]:
    d = hashlib.blake2b(key, digest_size=16).digest()
    # The second hash is forced odd so the probe sequence never collapses.
    return int.from_bytes(d[:8], "little"), int.from_bytes(d[8:], "little") | 1


def probes_for(bits_per_key: int) -> int:
    """Probe count minimising false positives: ``k = bits_per_key * ln 2``."""
    return min(max(round(bits_per_key * math.log(2)), 1), MAX_PROBES)


def build(keys: Iterable[bytes], bits_per_key: int) -> bytes:
    """Encode a filter over ``keys``. Ten bits per key gives about 1% false
    positives."""
    keys = list(keys)
    bits_per_key = max(bits_per_key, 1)
    k = probes_for(bits_per_key)
    nbytes = (max(len(keys) * bits_per_key, 64) + 7) // 8
    nbits = nbytes * 8
    bits = bytearray(nbytes)
    for key in keys:
        h1, h2 = _hash_pair(key)
        for _ in range(k):
            bit = h1 % nbits
            bits[bit >> 3] |= 1 << (bit & 7)
            h1 = (h1 + h2) & _MASK64
    bits.append(k)
    return bytes(bits)


class BloomFilter:
    """A decoded, read-only filter.

    A filter that cannot be decoded answers ``True`` for every key: damage
    costs performance, never correctness.
    """

    __slots__ = ("_bits", "_k", "_nbits")

    def __init__(self, data: bytes) -> None:
        self._bits = data[:-1]
        self._nbits = len(self._bits) * 8
        k = data[-1] if len(data) >= 2 else 0
        self._k = k if 1 <= k <= MAX_PROBES else 0

    def may_contain(self, key: bytes) -> bool:
        """False means ``key`` was definitely not added."""
        if self._k == 0:
            return True
        bits, nbits = self._bits, self._nbits
        h1, h2 = _hash_pair(key)
        for _ in range(self._k):
            bit = h1 % nbits
            if not bits[bit >> 3] & (1 << (bit & 7)):
                return False
            h1 = (h1 + h2) & _MASK64
        return True
