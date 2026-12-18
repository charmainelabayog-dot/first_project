"""The in-memory write buffer.

A classic memtable is a skiplist. In pure Python a skiplist costs a Python
function call per node visited, so this memtable is built from structures
that CPython implements in C:

* ``_versions`` maps each user key to its versions, oldest first. Point
  lookups are a dict lookup plus a short scan from the newest version.
* ``_sorted`` holds the distinct keys in order for iteration. New keys are
  appended to ``_unsorted`` and merged in lazily, the next time an iterator
  needs order. ``list.sort`` (Timsort) merges a sorted list with a short
  sorted tail in linear time.

Concurrency: one writer at a time (the DB serializes writes) and any number
of readers. Iterators work on a snapshot of the sorted key list; keys added
afterwards are newer than any sequence number such an iterator can read at,
so missing them is correct.
"""

from __future__ import annotations

import threading
from bisect import bisect_left
from collections.abc import Iterator

from strata.keys import Entry

#: Approximate bytes of Python object overhead per stored version.
ENTRY_OVERHEAD = 120


class Memtable:
    __slots__ = ("_lock", "_sorted", "_unsorted", "_versions", "count", "size")

    def __init__(self) -> None:
        self._versions: dict[bytes, list[tuple[int, int, bytes]]] = {}
        self._sorted: list[bytes] = []
        self._unsorted: list[bytes] = []
        self._lock = threading.Lock()  # guards _sorted and _unsorted
        self.size = 0  # approximate memory use in bytes
        self.count = 0  # number of versions

    def add(self, seq: int, kind: int, key: bytes, value: bytes) -> None:
        """Insert a version. Callers must serialize calls and pass increasing
        sequence numbers."""
        versions = self._versions.get(key)
        if versions is None:
            self._versions[key] = [(seq, kind, value)]
            with self._lock:
                self._unsorted.append(key)
        else:
            versions.append((seq, kind, value))
        self.size += len(key) + len(value) + ENTRY_OVERHEAD
        self.count += 1

    def get(self, key: bytes, seq: int) -> tuple[int, bytes] | None:
        """Return ``(kind, value)`` of the newest version of ``key`` with
        sequence number ``<= seq``, or None."""
        versions = self._versions.get(key)
        if versions is None:
            return None
        for s, kind, value in reversed(versions):
            if s <= seq:
                return kind, value
        return None

    @property
    def empty(self) -> bool:
        return self.count == 0

    def _sorted_keys(self) -> list[bytes]:
        with self._lock:
            if self._unsorted:
                # Build a new list rather than sorting in place: iterators
                # created earlier keep walking the list they captured.
                keys = self._sorted + self._unsorted
                keys.sort()
                self._sorted = keys
                self._unsorted = []
            return self._sorted

    def iter_from(self, start: bytes | None = None) -> Iterator[Entry]:
        """Iterate entries in internal key order, beginning at the first
        version of the first key ``>= start``.

        The key list is captured now, not when iteration begins, so the
        iterator never sees keys added after this call.
        """
        keys = self._sorted_keys()
        first = bisect_left(keys, start) if start is not None else 0
        return self._iterate(keys, first)

    def _iterate(self, keys: list[bytes], first: int) -> Iterator[Entry]:
        versions = self._versions
        for i in range(first, len(keys)):
            key = keys[i]
            for s, kind, value in reversed(versions[key]):
                yield key, -s, kind, value
