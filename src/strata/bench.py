"""A db_bench-style load generator: ``strata bench``."""

from __future__ import annotations

import os
import random
import shutil
import statistics
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass

from strata.db import DB
from strata.metrics import human_bytes
from strata.options import Options

BENCHMARKS = (
    "fillseq",
    "fillrandom",
    "overwrite",
    "readrandom",
    "readmissing",
    "readseq",
    "seekrandom",
    "compact",
)
DEFAULT = "fillrandom,readrandom,readmissing,readseq,seekrandom"


@dataclass
class Result:
    name: str
    ops: int
    seconds: float
    nbytes: int
    latencies: list[float]
    note: str = ""

    def __str__(self) -> str:
        if self.ops == 1:  # a single wait, e.g. "compact": rates would be meaningless
            return f"{self.name:<12}: {self.seconds:9.2f} s        ({self.note})"
        per_op = 1e6 * self.seconds / max(self.ops, 1)
        line = f"{self.name:<12}: {per_op:9.2f} µs/op {self.ops / self.seconds:12,.0f} ops/s"
        if self.nbytes:
            line += f" {self.nbytes / self.seconds / 2**20:8.1f} MiB/s"
        if self.latencies:
            q = statistics.quantiles(self.latencies, n=1000, method="inclusive")
            line += f"   p50 {1e6 * q[499]:7.1f} µs  p99 {1e6 * q[989]:7.1f} µs"
        if self.note:
            line += f"   ({self.note})"
        return line


class Bench:
    def __init__(self, db: DB, num: int, value_size: int, seed: int) -> None:
        self.db = db
        self.num = num
        self.value_size = value_size
        self.rng = random.Random(seed)
        self._values = os.urandom(1 << 20)

    @staticmethod
    def key(i: int) -> bytes:
        return b"%016d" % i

    def value(self) -> bytes:
        off = self.rng.randrange(len(self._values) - self.value_size)
        return self._values[off : off + self.value_size]

    def _timed(self, name: str, ops: int, op: Callable[[int], object], nbytes: int = 0) -> Result:
        lat: list[float] = []
        clock = time.perf_counter
        start = clock()
        for i in range(ops):
            t0 = clock()
            op(i)
            lat.append(clock() - t0)
        return Result(name, ops, clock() - start, nbytes, lat)

    def fillseq(self) -> Result:
        return self._timed(
            "fillseq",
            self.num,
            lambda i: self.db.put(self.key(i), self.value()),
            self.num * (16 + self.value_size),
        )

    def fillrandom(self) -> Result:
        n = self.num
        return self._timed(
            "fillrandom",
            n,
            lambda i: self.db.put(self.key(self.rng.randrange(n)), self.value()),
            n * (16 + self.value_size),
        )

    def overwrite(self) -> Result:
        r = self.fillrandom()
        r.name = "overwrite"
        return r

    def readrandom(self) -> Result:
        found = 0

        def op(i: int) -> None:
            nonlocal found
            found += self.db.get(self.key(self.rng.randrange(self.num))) is not None

        r = self._timed("readrandom", self.num, op)
        r.note = f"{found} of {self.num} found"
        return r

    def readmissing(self) -> Result:
        return self._timed(
            "readmissing", self.num, lambda i: self.db.get(b"%016d!" % self.rng.randrange(self.num))
        )

    def readseq(self) -> Result:
        start = time.perf_counter()
        n = nbytes = 0
        with self.db.scan(fill_cache=False) as it:
            for k, v in it:
                n += 1
                nbytes += len(k) + len(v)
        return Result("readseq", n, time.perf_counter() - start, nbytes, [])

    def seekrandom(self) -> Result:
        def op(i: int) -> None:
            with self.db.scan(self.key(self.rng.randrange(self.num))) as it:
                next(it, None)

        return self._timed("seekrandom", max(self.num // 10, 1), op)

    def compact(self) -> Result:
        start = time.perf_counter()
        self.db.wait_for_compactions()
        return Result("compact", 1, time.perf_counter() - start, 0, [], "waited for compactions")


def run(
    *,
    path: str | None,
    num: int,
    value_size: int,
    benchmarks: list[str],
    options: Options,
    seed: int = 0,
    keep: bool = False,
    show_metrics: bool = True,
) -> None:
    unknown = [b for b in benchmarks if b not in BENCHMARKS]
    if unknown:
        raise SystemExit(f"unknown benchmark(s): {', '.join(unknown)}; choose from {BENCHMARKS}")
    tmp = path is None
    directory = path or tempfile.mkdtemp(prefix="strata-bench-")
    print(
        f"strata bench: {num:,} keys, 16-byte keys, {value_size}-byte values, "
        f"compression={options.compression}, sync={options.sync}"
    )
    print(f"directory: {directory}")
    print("-" * 100)
    try:
        with DB(directory, options) as db:
            b = Bench(db, num, value_size, seed)
            for name in benchmarks:
                print(getattr(b, name)(), flush=True)
            if show_metrics:
                print("-" * 100)
                print(db.metrics())
        print(f"on-disk size: {human_bytes(_dir_size(directory))}")
    finally:
        if tmp and not keep:
            shutil.rmtree(directory, ignore_errors=True)
    if keep or not tmp:
        print(f"database kept at {directory}")


def _dir_size(path: str) -> int:
    return sum(e.stat().st_size for e in os.scandir(path) if e.is_file())
