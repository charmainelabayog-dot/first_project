"""Tuning options."""

from __future__ import annotations

from dataclasses import dataclass

KiB = 1024
MiB = 1024 * KiB


@dataclass(frozen=True)
class Options:
    """Database options. The defaults suit a general-purpose workload."""

    #: Size at which the active memtable is frozen and scheduled for flushing.
    memtable_size: int = 4 * MiB
    #: Frozen memtables allowed to wait for flushing before writes stall.
    max_immutable_memtables: int = 2
    #: Target size of an uncompressed data block.
    block_size: int = 4 * KiB
    #: Budget for the decoded-block cache; 0 disables it.
    block_cache_size: int = 32 * MiB
    #: Block compression: ``"none"`` or ``"zlib"``.
    compression: str = "none"
    #: Bloom filter density; 10 bits per key gives about 1% false positives.
    bloom_bits_per_key: int = 10
    #: Number of level-0 tables that triggers a level-0 compaction.
    l0_compaction_trigger: int = 4
    #: Number of level-0 tables at which each write is delayed by 1 ms.
    l0_slowdown_writes_trigger: int = 8
    #: Number of level-0 tables at which writes wait for compaction.
    l0_stop_writes_trigger: int = 12
    #: Maximum total size of level 1; each deeper level is larger by
    #: ``level_size_multiplier``.
    level_base_size: int = 10 * MiB
    level_size_multiplier: int = 10
    #: Size at which compaction starts a new output table.
    target_file_size: int = 2 * MiB
    #: Default for ``sync=`` on writes: fsync the log before acknowledging.
    sync: bool = False

    def __post_init__(self) -> None:
        positive = (
            "memtable_size",
            "max_immutable_memtables",
            "block_size",
            "bloom_bits_per_key",
            "l0_compaction_trigger",
            "level_base_size",
            "target_file_size",
        )
        for name in positive:
            if getattr(self, name) <= 0:
                raise ValueError(f"Options.{name} must be positive")
        if self.block_cache_size < 0:
            raise ValueError("Options.block_cache_size must not be negative")
        if self.level_size_multiplier < 2:
            raise ValueError("Options.level_size_multiplier must be at least 2")
        if self.compression not in ("none", "zlib"):
            raise ValueError(f"unknown compression {self.compression!r}")
        if not (
            self.l0_compaction_trigger
            <= self.l0_slowdown_writes_trigger
            <= self.l0_stop_writes_trigger
        ):
            raise ValueError("level-0 triggers must satisfy compaction <= slowdown <= stop")
