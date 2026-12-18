"""Concurrent readers, writers, scans and background work."""

from __future__ import annotations

import random
import threading
import time

import strata


def run_threads(targets, *args) -> list[BaseException]:
    errors: list[BaseException] = []

    def wrap(fn):
        def run():
            try:
                fn(*args)
            except BaseException as e:  # noqa: BLE001 - reported by the test
                errors.append(e)

        return run

    threads = [threading.Thread(target=wrap(t)) for t in targets]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return errors


def test_batches_are_never_observed_half_applied(db: strata.DB) -> None:
    """A writer updates two keys in one batch; readers on snapshots must see
    both at the same version, while flushes and compactions run underneath."""
    stop = threading.Event()

    def writer() -> None:
        # Keep writing until the readers have overlapped with plenty of
        # writes, however the threads happen to be scheduled.
        try:
            i = 0
            while i < 1500 or (reads < 200 and i < 200_000):
                v = b"%06d" % i + b"." * 40
                db.write(strata.WriteBatch().put(b"x", v).put(b"y", v).put(b"pad%d" % i, v))
                i += 1
        finally:
            stop.set()

    reads = 0

    def reader() -> None:
        nonlocal reads
        while not stop.is_set():
            with db.snapshot() as snap:
                assert snap.get(b"x") == snap.get(b"y")
            pairs = dict(db.scan(b"x", b"z"))
            assert pairs.get(b"x") == pairs.get(b"y")
            reads += 1
            # Yield the GIL. Without this, CPU-bound readers starve the
            # writer (CPython's convoy effect: every log write releases the
            # GIL and must wait out a 5 ms switch interval to get it back),
            # and the test takes ~40 s instead of under one.
            time.sleep(0)

    errors = run_threads([writer, reader, reader])
    assert not errors, errors
    assert reads >= 200, "readers barely overlapped the writer"
    assert db.metrics().compactions > 0


def test_parallel_writers_and_readers(db: strata.DB) -> None:
    writers, per_writer = 4, 600

    def writer(w: int) -> None:
        for i in range(per_writer):
            db.put(b"w%d-%04d" % (w, i), b"%d" % i)
            if i % 50 == 0:
                db.delete(b"w%d-%04d" % (w, i))

    def reader() -> None:
        rng = random.Random()
        for _ in range(2000):
            w, i = rng.randrange(writers), rng.randrange(per_writer)
            v = db.get(b"w%d-%04d" % (w, i))
            assert v is None or v == b"%d" % i
        keys = [k for k, _ in db.scan()]
        assert keys == sorted(keys)

    targets = [lambda w=w: writer(w) for w in range(writers)] + [reader] * 3
    errors = run_threads(targets)
    assert not errors, errors
    db.wait_for_compactions()
    expected = {
        b"w%d-%04d" % (w, i): b"%d" % i for w in range(writers) for i in range(per_writer) if i % 50
    }
    assert dict(db.scan()) == expected


def test_close_while_writers_are_active(db_path: str, tiny: strata.Options) -> None:
    db = strata.open(db_path, tiny)
    acked: list[bytes] = []

    def writer() -> None:
        i = 0
        while True:
            key = b"%06d" % i
            try:
                db.put(key, b"v" * 30)
            except strata.ClosedError:
                return
            acked.append(key)
            i += 1

    t = threading.Thread(target=writer)
    t.start()
    while len(acked) < 300:
        pass
    db.close()
    t.join()
    with strata.open(db_path, tiny) as db2:
        stored = {k for k, _ in db2.scan()}
    assert set(acked) <= stored  # every acknowledged write survived
