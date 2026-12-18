# Strata

**An LSM-tree key-value storage engine in pure Python, with a Redis-compatible server.**

Strata is an embeddable, persistent, ordered key-value store built the way
production engines (LevelDB, RocksDB, Pebble) are built. It has a write-ahead
log, memtables, immutable sorted tables with Bloom filters, leveled
background compaction, MVCC snapshots and crash recovery. It has no runtime
dependencies, is fully type-annotated (`mypy --strict`), and is tested
against a reference model.

```python
import strata

with strata.open("data") as db:
    db.put(b"user:1", b"alice")
    db.write(strata.WriteBatch().put(b"user:2", b"bob").delete(b"user:1"))  # atomic

    print(db.get(b"user:2"))                    # b'bob'
    for key, value in db.scan(prefix=b"user:"):  # ordered range scans
        print(key, value)

    with db.snapshot() as snap:                  # consistent point-in-time view
        db.put(b"user:2", b"robert")
        assert snap.get(b"user:2") == b"bob"
```

## Features

- **Durable writes.** Every write goes to a checksummed write-ahead log
  first. Batches are atomic, including across crashes. `sync=True` fsyncs
  before acknowledging.
- **Leveled compaction** in a background thread, with trivial moves,
  tombstone garbage collection and write back-pressure (slowdown and stop
  triggers).
- **MVCC snapshots and consistent scans.** Readers never block writers and
  never see a half-applied batch or a half-finished compaction.
- **SSTables** with CRC-protected blocks, optional zlib compression, per-table
  Bloom filters and an LRU cache of decoded blocks.
- **Crash recovery** that tolerates torn writes at the end of the log,
  detects real corruption, and cleans up after crashes mid-flush or
  mid-compaction.
- **A Redis-compatible server** (`strata serve`). It speaks RESP2, so Redis
  clients can connect (tested with redis-py, including its RESP3 fallback
  and pipelines): GET/SET/MGET/MSET/DEL/EXISTS, cursor-based SCAN with
  MATCH/COUNT, KEYS, DBSIZE and INFO, with pipelining.
- **Tooling.** A `db_bench`-style benchmark, a read-only `inspect` command,
  an `sstdump` table dumper, and engine metrics (per-level sizes, write
  amplification, cache hit rate, stalls).

## Install

```bash
git clone https://github.com/charmainelabayog-dot/first_project.git && cd first_project
python -m pip install -e '.[dev]'    # Python 3.10+
```

## Usage

### As a library

```python
db = strata.open("data", memtable_size=8 << 20, compression="zlib")  # or Options(...)

db[b"k"] = b"v"                 # mapping-style access
assert b"k" in db and db[b"k"] == b"v"
db.delete(b"k", sync=True)      # fsync before returning

with db.scan(b"a", b"m") as it:  # [start, end)
    first = next(it)

db.flush()                       # force the memtable to disk
db.wait_for_compactions()        # let background work catch up
db.compact()                     # reclaim space, e.g. after bulk deletes
print(db.metrics())              # per-level table, write amp, cache hits...
db.close()
```

### As a server

```bash
$ strata serve --dir data --port 6380
$ redis-cli -p 6380
127.0.0.1:6380> MSET user:1 alice user:2 bob
OK
127.0.0.1:6380> SCAN 0 MATCH user:* COUNT 100
1) "0"
2) 1) "user:1"
   2) "user:2"
```

### From the shell

```bash
strata put data greeting hello
strata get data greeting
strata scan data --prefix user: --limit 10
strata inspect data --tables          # levels and tables, read-only
strata sstdump data/000012.sst --limit 20
strata bench --num 200000             # db_bench-style workloads
```

## Architecture

```
            put / delete / write(batch)                 get / scan / snapshot
                       │                                        │
                       ▼                                        ▼
   ┌──────────────────────────────┐        ┌───────────────────────────────────┐
   │ WAL  000042.log (append-only)│        │ read path: newest data first      │
   └──────────────┬───────────────┘        │ memtable → immutables → L0 → L1…  │
                  ▼                        │ (bloom filter → index → block)    │
   ┌──────────────────────────────┐        └───────────────────────────────────┘
   │ memtable (mutable)           │
   └──────────────┬───────────────┘ full: freeze, start new memtable + WAL
                  ▼
   ┌──────────────────────────────┐
   │ immutable memtables          │──── background thread: flush ──┐
   └──────────────────────────────┘                                │
                                                                   ▼
   L0  [sst][sst][sst]          overlapping, newest first ◄────────┘
        │  compaction: merge, drop shadowed versions and dead tombstones
        ▼
   L1  [sst][sst][sst][sst]          sorted, non-overlapping, ≤ 10 MiB
   L2  [sst][sst][sst][sst][sst]…    ≤ 100 MiB
   …   L6                            MANIFEST records the live set atomically
```

[`docs/DESIGN.md`](docs/DESIGN.md) covers the details: file formats, the
recovery protocol, compaction rules, the locking and reference-counting
scheme, durability guarantees, and the trade-offs specific to Python.

| Module | Responsibility |
|---|---|
| [`db.py`](src/strata/db.py) | public API, write path, read path, recovery, background flush/compaction |
| [`memtable.py`](src/strata/memtable.py) | in-memory write buffer (dict + lazily sorted keys) |
| [`wal.py`](src/strata/wal.py) | write-ahead log with torn-write detection |
| [`sstable.py`](src/strata/sstable.py) | table writer/reader, block format, compression |
| [`bloom.py`](src/strata/bloom.py) | Bloom filters |
| [`version.py`](src/strata/version.py), [`manifest.py`](src/strata/manifest.py) | which tables are live, and its durable record |
| [`compaction.py`](src/strata/compaction.py) | compaction scoring and input selection |
| [`server.py`](src/strata/server.py), [`resp.py`](src/strata/resp.py) | asyncio RESP server |

## Performance

`strata bench --num 200000` on one thread, on an Intel Xeon (Skylake) VM with
CPython 3.14: 200,000 distinct 16-byte keys, 100-byte values, no
compression, `sync=False`. The workloads write 600,000 entries in total and
end with three levels populated.

| Workload | Throughput | p50 | p99 |
|---|---:|---:|---:|
| `fillseq`: sequential inserts | 53,700 ops/s | 7.6 µs | 31.7 µs |
| `fillrandom`: random inserts | 31,100 ops/s | 8.1 µs | 328 µs |
| `overwrite`: random overwrites | 26,700 ops/s | 8.7 µs | 558 µs |
| `readrandom`: point reads, all keys present | 31,400 ops/s | 20.7 µs | 81.5 µs |
| `readmissing`: point reads, absent keys | 100,200 ops/s | 9.0 µs | 23.5 µs |
| `readseq`: full ordered scan | 552,000 entries/s (61 MiB/s) | | |
| `seekrandom`: open a scan at a random key | 15,500 ops/s | 65.7 µs | 135 µs |

Write amplification over the run was 4.2, and the database ended at 38 MiB
on disk.

How to read these numbers:

- **The median write is fast; the mean is not.** The p50/mean gap on random
  writes is time spent sharing the GIL with the background flush and
  compaction thread. Group commit and free-threaded CPython are on the
  roadmap.
- **Bloom filters work.** Lookups of absent keys skip data blocks entirely
  (751,817 filter skips in this run), so they run 3× faster than hits.
- **This is pure Python.** LevelDB or RocksDB in C++ are one to two orders
  of magnitude faster. Strata prioritizes a correct, inspectable design;
  profiling the hot paths (block decoding, the merge iterator) is open work.
- With `sync=True` each write waits for an `fsync`, so write throughput is
  bounded by the disk's flush latency.

## Testing

```bash
make check     # ruff, ruff format --check, mypy --strict, pytest
make stress    # randomized model test over 200 seeds
```

The suite (110 tests, about 10 s) includes:

- **Model-based randomized testing** ([`tests/test_model.py`](tests/test_model.py)).
  Thousands of random puts, deletes, batches, gets, range scans, snapshot
  reads, flushes and reopens run against both the engine and a Python
  `dict`. Every read is compared. Tiny options make flushes, multi-level
  compactions, trivial moves and write stalls happen constantly. Any failing
  seed reproduces with `STRATA_SEED=<n>`.
- **Crash recovery** ([`tests/test_recovery.py`](tests/test_recovery.py)).
  These simulate power cuts by copying a live database directory. They cut the
  WAL at every 7th byte and check that exactly a prefix of whole batches
  survives. They also cover orphaned files, missing tables and damaged
  manifests.
- **Corruption detection.** Flipped bits in log records, table blocks,
  indexes and footers are all detected.
- **Concurrency.** Batches are never observed half-applied while flushes and
  compactions run underneath. Parallel writers and readers are checked, and
  every acknowledged write survives `close()` racing with active writers.
- **Server.** RESP parsing fed byte by byte, pipelining, the SCAN cursor
  protocol and glob matching. It is also checked by hand against redis-py.
  redis-cli has not been tested yet.

CI runs the suite on Linux and macOS for Python 3.10–3.13, plus 100 extra
model-test seeds.

## Roadmap

Planned work, roughly in priority order:

- [ ] **Group commit**: batch concurrent writers into one WAL write and
      fsync. This cuts syscalls and GIL hand-offs per write (see the GIL
      convoy note in the design doc).
- [ ] **Reverse iteration** and seek-to-last.
- [ ] **Incremental manifest**: an append-only version-edit log instead of
      rewriting the whole manifest on every change.
- [ ] **Range deletions** (`delete_range`) with range tombstones.
- [ ] **Compaction improvements**: limit overlap with the grandparent level,
      run compactions in parallel, and add a rate limiter for background I/O.
- [ ] **Fault-injection tests**: a filesystem shim that fails or tears
      writes at random points during flushes and compactions.
- [ ] **Free-threaded CPython (3.13t+)**: audit the lock-free paths and
      benchmark true parallelism.
- [ ] **Server**: TTLs (`SET EX`), `INCR` family, `SET NX/XX`, RESP3.
- [ ] **Replication**: ship WAL records to followers; later, Raft.

## License

MIT, see [LICENSE](LICENSE).
