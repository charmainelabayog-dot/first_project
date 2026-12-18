"""Engine metrics."""

from __future__ import annotations

from dataclasses import dataclass, field


def human_bytes(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if abs(n) < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    raise AssertionError("unreachable")


@dataclass
class LevelMetrics:
    files: int = 0
    size: int = 0
    score: float = 0.0
    compactions: int = 0  # compactions (and flushes, for level 0) that wrote into this level
    bytes_read: int = 0  # bytes read by those compactions
    bytes_written: int = 0  # bytes written into this level


@dataclass
class Metrics:
    levels: list[LevelMetrics] = field(default_factory=list)
    memtable_size: int = 0
    memtable_entries: int = 0
    immutable_memtables: int = 0
    last_seq: int = 0
    snapshots: int = 0
    user_bytes: int = 0  # encoded size of batches committed by callers
    wal_bytes: int = 0
    flushes: int = 0
    compactions: int = 0
    trivial_moves: int = 0
    write_stalls: int = 0
    write_slowdowns: int = 0
    cache_hits: int = 0
    cache_misses: int = 0
    cache_size: int = 0
    filter_skips: int = 0
    background_error: str | None = None

    @property
    def total_table_bytes(self) -> int:
        return sum(lv.size for lv in self.levels)

    @property
    def write_amplification(self) -> float:
        """Bytes written to disk (log, flushes, compactions) per byte written
        by callers."""
        if not self.user_bytes:
            return 0.0
        written = self.wal_bytes + sum(lv.bytes_written for lv in self.levels)
        return written / self.user_bytes

    def __str__(self) -> str:
        rows = ["level  files      size  score  compactions      read   written"]
        for i, lv in enumerate(self.levels):
            rows.append(
                f"L{i:<5} {lv.files:5d} {human_bytes(lv.size):>9} {lv.score:6.2f} "
                f"{lv.compactions:12d} {human_bytes(lv.bytes_read):>9} "
                f"{human_bytes(lv.bytes_written):>9}"
            )
        lookups = self.cache_hits + self.cache_misses
        hit_rate = f"{100 * self.cache_hits / lookups:.1f}%" if lookups else "n/a"
        rows += [
            f"memtable: {human_bytes(self.memtable_size)} in {self.memtable_entries} entries, "
            f"{self.immutable_memtables} immutable waiting",
            f"flushes: {self.flushes}  compactions: {self.compactions} "
            f"(trivial moves: {self.trivial_moves})",
            f"write stalls: {self.write_stalls}  slowdowns: {self.write_slowdowns}",
            f"user bytes: {human_bytes(self.user_bytes)}  "
            f"write amplification: {self.write_amplification:.2f}",
            f"block cache: {human_bytes(self.cache_size)}, hit rate {hit_rate}; "
            f"bloom filter skips: {self.filter_skips}",
            f"last seq: {self.last_seq}  live snapshots: {self.snapshots}",
        ]
        if self.background_error:
            rows.append(f"BACKGROUND ERROR: {self.background_error}")
        return "\n".join(rows)
