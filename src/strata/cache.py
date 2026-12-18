"""A thread-safe LRU cache of decoded sstable blocks."""

from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Hashable

from strata.keys import Entry

#: Approximate Python object overhead charged per cached entry.
_ENTRY_CHARGE = 100


class BlockCache:
    """Caches decoded blocks, charging each against a byte budget.

    Blocks are cached decoded because decoding, not I/O, dominates the cost
    of reading a block in Python.
    """

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._lock = threading.Lock()
        self._blocks: OrderedDict[Hashable, tuple[list[Entry], int]] = OrderedDict()
        self._used = 0
        self.hits = 0
        self.misses = 0

    @staticmethod
    def charge(raw_size: int, entries: list[Entry]) -> int:
        return raw_size + _ENTRY_CHARGE * len(entries)

    def get(self, key: Hashable) -> list[Entry] | None:
        with self._lock:
            item = self._blocks.get(key)
            if item is None:
                self.misses += 1
                return None
            self._blocks.move_to_end(key)
            self.hits += 1
            return item[0]

    def put(self, key: Hashable, entries: list[Entry], charge: int) -> None:
        if charge > self.capacity:
            return
        with self._lock:
            if key in self._blocks:
                return
            self._blocks[key] = (entries, charge)
            self._used += charge
            while self._used > self.capacity:
                _, (_, evicted) = self._blocks.popitem(last=False)
                self._used -= evicted

    @property
    def used(self) -> int:
        return self._used

    def __len__(self) -> int:
        return len(self._blocks)
