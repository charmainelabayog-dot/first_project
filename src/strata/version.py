"""Versions: immutable snapshots of which tables make up the tree.

Level 0 holds tables flushed from memtables; their key ranges may overlap,
and a newer table shadows an older one. Levels 1 and deeper are sorted runs:
tables within a level never overlap, not even on a single user key, so a
lookup touches at most one table per level. Data in a shallower level is
always newer than data for the same key in a deeper level.

Versions and tables are reference counted (under the DB mutex): a reader pins
the version it started on, and a table file is deleted once no version that
lists it is pinned.
"""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field
from itertools import pairwise

from strata.errors import StrataError
from strata.keys import Entry
from strata.options import Options
from strata.sstable import TableReader

NUM_LEVELS = 7


@dataclass(eq=False)
class FileMeta:
    num: int
    size: int
    entries: int
    smallest: bytes
    smallest_seq: int
    largest: bytes
    largest_seq: int
    min_seq: int
    max_seq: int
    reader: TableReader = field(repr=False)
    refs: int = field(default=0, repr=False)

    @property
    def largest_pos(self) -> tuple[bytes, int]:
        """The table's largest entry as a sortable position."""
        return (self.largest, -self.largest_seq)

    def overlaps(self, lo: bytes, hi: bytes) -> bool:
        """Whether the table's user-key range intersects ``[lo, hi]``."""
        return self.largest >= lo and self.smallest <= hi


def max_bytes_for_level(opts: Options, level: int) -> float:
    size = float(opts.level_base_size)
    for _ in range(1, level):
        size *= opts.level_size_multiplier
    return size


class Version:
    __slots__ = ("_largest", "file_nums", "levels", "refs", "score", "score_level", "scores")

    def __init__(self, levels: list[list[FileMeta]], opts: Options) -> None:
        self.levels = levels
        self.refs = 0
        self.file_nums = frozenset(f.num for files in levels for f in files)
        self._largest = [[f.largest for f in files] for files in levels]
        self.scores = [0.0] * NUM_LEVELS
        self.scores[0] = len(levels[0]) / opts.l0_compaction_trigger
        for level in range(1, NUM_LEVELS - 1):  # the last level is never compacted
            self.scores[level] = self.level_size(level) / max_bytes_for_level(opts, level)
        self.score_level = max(range(NUM_LEVELS), key=self.scores.__getitem__)
        self.score = self.scores[self.score_level]

    def level_size(self, level: int) -> int:
        return sum(f.size for f in self.levels[level])

    def files(self) -> list[FileMeta]:
        return [f for files in self.levels for f in files]

    def overlapping(self, level: int, lo: bytes, hi: bytes) -> list[FileMeta]:
        return [f for f in self.levels[level] if f.overlaps(lo, hi)]

    def find_start(self, level: int, key: bytes) -> int:
        """Index of the first table in a sorted level whose largest key is
        ``>= key``."""
        return bisect_left(self._largest[level], key)

    def get(self, key: bytes, seq: int) -> Entry | None:
        """The newest version of ``key`` visible at ``seq`` among the tables."""
        best: Entry | None = None
        for f in self.levels[0]:
            if f.smallest <= key <= f.largest:
                e = f.reader.get(key, seq)
                if e is not None and (best is None or e < best):  # smaller -seq is newer
                    best = e
        if best is not None:
            return best
        for level in range(1, NUM_LEVELS):
            files = self.levels[level]
            i = self.find_start(level, key)
            if i < len(files) and files[i].smallest <= key:
                e = files[i].reader.get(key, seq)
                if e is not None:
                    return e
        return None


@dataclass
class VersionEdit:
    deleted: set[tuple[int, int]] = field(default_factory=set)  # (level, file number)
    added: list[tuple[int, FileMeta]] = field(default_factory=list)
    compact_pointer: tuple[int, tuple[bytes, int]] | None = None

    def delete_file(self, level: int, f: FileMeta) -> None:
        self.deleted.add((level, f.num))

    def add_file(self, level: int, f: FileMeta) -> None:
        self.added.append((level, f))


def apply_edit(base: Version, edit: VersionEdit) -> list[list[FileMeta]]:
    """Return the levels of ``base`` with ``edit`` applied, checking the
    level invariants. Violations are engine bugs and raise StrataError
    before anything is persisted."""
    levels: list[list[FileMeta]] = []
    for level in range(NUM_LEVELS):
        files = [f for f in base.levels[level] if (level, f.num) not in edit.deleted]
        files.extend(f for lvl, f in edit.added if lvl == level)
        if level == 0:
            files.sort(key=lambda f: f.num)
        else:
            files.sort(key=lambda f: f.smallest)
            for a, b in pairwise(files):
                if a.largest >= b.smallest:
                    raise StrataError(
                        f"internal error: tables {a.num} and {b.num} overlap in level {level}"
                    )
        levels.append(files)
    return levels
