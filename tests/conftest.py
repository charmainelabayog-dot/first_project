from __future__ import annotations

import pathlib

import pytest

import strata

# Options that force flushes, multi-level compactions, many blocks per table
# and write back-pressure after only a few kilobytes of data.
TINY = strata.Options(
    memtable_size=4 << 10,
    max_immutable_memtables=2,
    block_size=256,
    block_cache_size=64 << 10,
    l0_compaction_trigger=2,
    l0_slowdown_writes_trigger=4,
    l0_stop_writes_trigger=6,
    level_base_size=16 << 10,
    level_size_multiplier=4,
    target_file_size=4 << 10,
)


@pytest.fixture
def tiny() -> strata.Options:
    return TINY


@pytest.fixture
def db_path(tmp_path: pathlib.Path) -> str:
    return str(tmp_path / "db")


@pytest.fixture
def db(db_path: str, tiny: strata.Options):
    with strata.open(db_path, tiny) as d:
        yield d
