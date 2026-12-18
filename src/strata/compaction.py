"""Choosing compactions.

Leveled compaction, after LevelDB. Each version carries a score per level:
the number of level-0 tables over ``l0_compaction_trigger``, and for deeper
levels the level's size over its budget. The level with the highest score
compacts once its score reaches 1:

* Level 0: every level-0 table (their ranges overlap, so they move together)
  plus every level-1 table overlapping their combined range.
* Level n >= 1: one table, chosen round-robin through the key space with a
  per-level "compact pointer", plus the overlapping tables of level n+1.

A single input table with nothing to merge against is moved down a level
without being rewritten (a "trivial move").
"""

from __future__ import annotations

from dataclasses import dataclass

from strata.version import NUM_LEVELS, FileMeta, Version


@dataclass
class Compaction:
    level: int
    version: Version
    inputs: list[FileMeta]  # from `level`
    overlapping: list[FileMeta]  # from `level + 1`

    @property
    def output_level(self) -> int:
        return self.level + 1

    def is_trivial_move(self) -> bool:
        return len(self.inputs) == 1 and not self.overlapping

    @property
    def input_bytes(self) -> int:
        return sum(f.size for f in self.inputs) + sum(f.size for f in self.overlapping)


def pick_compaction(
    v: Version, compact_pointers: list[tuple[bytes, int] | None]
) -> Compaction | None:
    if v.score < 1:
        return None
    level = v.score_level
    if level == 0:
        inputs = list(v.levels[0])
    else:
        files = v.levels[level]
        ptr = compact_pointers[level]
        idx = 0
        if ptr is not None:
            idx = next((i for i, f in enumerate(files) if f.largest_pos > ptr), 0)
        inputs = [files[idx]]
    lo = min(f.smallest for f in inputs)
    hi = max(f.largest for f in inputs)
    return Compaction(level, v, inputs, v.overlapping(level + 1, lo, hi))


class BaseLevelChecker:
    """Answers "does any level below the output hold this key?" for keys
    presented in increasing order, in amortized O(1) per key.

    A tombstone may only be dropped when no deeper level could still hold an
    older version of the key that it hides.
    """

    def __init__(self, version: Version, first_level: int) -> None:
        self._levels = [version.levels[lvl] for lvl in range(first_level, NUM_LEVELS)]
        self._ptrs = [0] * len(self._levels)

    def is_base_level(self, key: bytes) -> bool:
        for li, files in enumerate(self._levels):
            p = self._ptrs[li]
            while p < len(files):
                f = files[p]
                if key <= f.largest:
                    if key >= f.smallest:
                        self._ptrs[li] = p
                        return False
                    break
                p += 1
            self._ptrs[li] = p
        return True
