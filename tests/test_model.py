"""Randomized model-based testing.

Random operations run against the engine and against a plain dict (the
model). Every read is checked against the model, including reads through
snapshots taken earlier, which are checked against frozen copies of the
model. Tiny options make flushes, compactions, trivial moves and write
stalls happen constantly, and the database is closed and reopened at random.

A failure prints the seed; rerun it with ``STRATA_SEED=<seed> pytest
tests/test_model.py``. Run more seeds with ``STRATA_SEEDS=200``
and longer histories with ``STRATA_OPS=20000``.
"""

from __future__ import annotations

import os
import random

import pytest

import strata
from helpers import assert_tables_match_manifest

SEEDS = (
    [int(os.environ["STRATA_SEED"])]
    if "STRATA_SEED" in os.environ
    else list(range(int(os.environ.get("STRATA_SEEDS", "6"))))
)
OPS = int(os.environ.get("STRATA_OPS", "2500"))


def random_key(rng: random.Random) -> bytes:
    # A small key space forces overwrites and deletes of existing keys;
    # the variable suffix exercises key lengths and ordering.
    return b"k%03d" % rng.randrange(300) + b"x" * rng.choice([0, 0, 0, 1, 5])


def random_value(rng: random.Random, i: int) -> bytes:
    size = rng.choice([0, 1, 10, 50, 50, 200, 1500])
    return (b"%d:" % i + rng.randbytes(size))[: max(size, 1)]


def expected_scan(model: dict[bytes, bytes], start: bytes | None, end: bytes | None):
    return sorted(
        (k, v)
        for k, v in model.items()
        if (start is None or k >= start) and (end is None or k < end)
    )


@pytest.mark.parametrize("seed", SEEDS)
def test_random_operations_match_model(seed: int, db_path: str, tiny: strata.Options) -> None:
    rng = random.Random(seed)
    model: dict[bytes, bytes] = {}
    snapshots: list[tuple[strata.Snapshot, dict[bytes, bytes]]] = []
    flushes = compactions = 0  # summed over sessions: metrics reset on reopen

    def tally(d: strata.DB) -> None:
        nonlocal flushes, compactions
        m = d.metrics()
        flushes += m.flushes
        compactions += m.compactions + m.trivial_moves

    db = strata.open(db_path, tiny)
    try:
        for i in range(OPS):
            r = rng.random()
            if r < 0.35:
                k, v = random_key(rng), random_value(rng, i)
                db.put(k, v)
                model[k] = v
            elif r < 0.50:
                k = random_key(rng)
                db.delete(k)
                model.pop(k, None)
            elif r < 0.58:
                batch = strata.WriteBatch()
                for _ in range(rng.randrange(1, 12)):
                    k = random_key(rng)
                    if rng.random() < 0.7:
                        v = random_value(rng, i)
                        batch.put(k, v)
                        model[k] = v
                    else:
                        batch.delete(k)
                        model.pop(k, None)
                db.write(batch)
            elif r < 0.80:
                k = random_key(rng)
                assert db.get(k) == model.get(k), f"seed {seed} op {i}: get({k!r})"
            elif r < 0.85:
                lo, hi = sorted([random_key(rng), random_key(rng)])
                start = rng.choice([None, lo])
                end = rng.choice([None, hi])
                assert list(db.scan(start, end)) == expected_scan(model, start, end), (
                    f"seed {seed} op {i}: scan({start!r}, {end!r})"
                )
            elif r < 0.90:
                if len(snapshots) < 4 and rng.random() < 0.5:
                    snapshots.append((db.snapshot(), dict(model)))
                elif snapshots:
                    snap, frozen = snapshots[rng.randrange(len(snapshots))]
                    k = random_key(rng)
                    assert snap.get(k) == frozen.get(k), f"seed {seed} op {i}: snapshot get"
                    if rng.random() < 0.3:
                        assert list(snap.scan()) == expected_scan(frozen, None, None)
                    if rng.random() < 0.3:
                        snap.close()
                        snapshots.remove((snap, frozen))
            elif r < 0.93:
                db.flush()
            elif r < 0.945:
                db.wait_for_compactions()
            elif r < 0.95:
                db.compact()
            elif r < 0.96:
                for snap, _ in snapshots:
                    snap.close()
                snapshots.clear()
                tally(db)
                db.close()
                assert_tables_match_manifest(db_path)
                db = strata.open(db_path, tiny)
        # Final full verification, before and after a reopen.
        assert list(db.scan()) == sorted(model.items())
        tally(db)
        assert flushes > 0 and compactions > 0, "the test never exercised compaction"
        for snap, _ in snapshots:
            snap.close()
        db.close()
        assert_tables_match_manifest(db_path)
        db = strata.open(db_path, tiny)
        assert list(db.scan()) == sorted(model.items())
        assert all(db.get(k) == v for k, v in model.items())
    finally:
        db.close()
