"""Command-line interface: ``strata <command>``."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from collections.abc import Sequence

from strata import __version__, bench
from strata.db import DB, table_file_name
from strata.errors import StrataError
from strata.keys import format_entry
from strata.manifest import MANIFEST_FILE, read_manifest
from strata.metrics import human_bytes
from strata.options import MiB, Options
from strata.sstable import TableReader


def _escape(b: bytes, limit: int = 80) -> str:
    text = repr(b)[2:-1]
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _options(args: argparse.Namespace) -> Options:
    return Options(
        memtable_size=int(args.memtable_mb * MiB),
        block_cache_size=int(args.cache_mb * MiB),
        compression=args.compression,
        sync=args.sync,
    )


def _add_db_options(p: argparse.ArgumentParser) -> None:
    p.add_argument("--memtable-mb", type=float, default=4, help="memtable size (default 4)")
    p.add_argument("--cache-mb", type=float, default=32, help="block cache size (default 32)")
    p.add_argument("--compression", choices=("none", "zlib"), default="none")
    p.add_argument("--sync", action="store_true", help="fsync the log on every write")


def cmd_serve(args: argparse.Namespace) -> int:
    from strata.server import Server

    async def main() -> None:
        with DB(args.dir, _options(args)) as db:
            server = Server(db, args.host, args.port)
            await server.start()
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                with contextlib.suppress(NotImplementedError):  # Windows
                    loop.add_signal_handler(sig, stop.set)
            print(
                f"strata {__version__} serving {args.dir} on {server.host}:{server.port}",
                file=sys.stderr,
            )
            serving = asyncio.ensure_future(server.serve_forever())
            await stop.wait()
            serving.cancel()
            await server.close()

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
    return 0


def cmd_bench(args: argparse.Namespace) -> int:
    bench.run(
        path=args.dir,
        num=args.num,
        value_size=args.value_size,
        benchmarks=[b for b in args.benchmarks.split(",") if b],
        options=_options(args),
        seed=args.seed,
        keep=args.keep,
    )
    return 0


def cmd_inspect(args: argparse.Namespace) -> int:
    """Describe a database from its manifest, without opening it."""
    m = read_manifest(args.dir)
    if m is None:
        print(f"{args.dir}: no MANIFEST (not a strata database?)", file=sys.stderr)
        return 1
    print(f"last seq {m.last_seq}, next file {m.next_file}, oldest live log {m.log_num:06d}")
    print(f"{'level':<6}{'tables':>7}{'size':>11}  key range")
    for i, level in enumerate(m.levels):
        size = sum(t.size for t in level)
        rng = ""
        if level:
            lo, hi = min(t.smallest for t in level), max(t.largest for t in level)
            rng = f"{_escape(lo, 30)} .. {_escape(hi, 30)}"
        print(f"L{i:<5}{len(level):>7}{human_bytes(size):>11}  {rng}")
        if args.tables:
            for t in level:
                print(
                    f"      {table_file_name(t.num)} {human_bytes(t.size):>10}"
                    f" {t.entries:>9} entries  seq {t.min_seq}..{t.max_seq}"
                    f"  {_escape(t.smallest, 20)} .. {_escape(t.largest, 20)}"
                )
    logs = sorted(n for n in os.listdir(args.dir) if n.endswith(".log"))
    for name in logs:
        print(f"log {name}: {human_bytes(os.path.getsize(os.path.join(args.dir, name)))}")
    return 0


def cmd_sstdump(args: argparse.Namespace) -> int:
    reader = TableReader(args.file)
    try:
        print(f"{args.file}: {reader.num_blocks} data blocks")
        for n, entry in enumerate(reader.iter_from(None, fill_cache=False)):
            if args.limit and n >= args.limit:
                print("...")
                break
            print(f"{format_entry(entry)} => {_escape(entry[3])}")
    finally:
        reader.close()
    return 0


def _open_existing(path: str) -> DB:
    """Open a database that must already exist, so a mistyped path is an
    error rather than a new, empty database."""
    if not os.path.exists(os.path.join(path, MANIFEST_FILE)):
        raise FileNotFoundError(f"{path}: not a strata database (no {MANIFEST_FILE})")
    return DB(path)


def cmd_get(args: argparse.Namespace) -> int:
    with _open_existing(args.dir) as db:
        value = db.get(os.fsencode(args.key))
    if value is None:
        print("(not found)", file=sys.stderr)
        return 1
    sys.stdout.buffer.write(value + b"\n")
    return 0


def cmd_put(args: argparse.Namespace) -> int:
    with DB(args.dir) as db:  # creates the database if needed
        db.put(os.fsencode(args.key), os.fsencode(args.value), sync=True)
    return 0


def cmd_delete(args: argparse.Namespace) -> int:
    with _open_existing(args.dir) as db:
        db.delete(os.fsencode(args.key), sync=True)
    return 0


def cmd_scan(args: argparse.Namespace) -> int:
    start = os.fsencode(args.start) if args.start else None
    end = os.fsencode(args.end) if args.end else None
    prefix = os.fsencode(args.prefix) if args.prefix else None
    with _open_existing(args.dir) as db, db.scan(start, end, prefix=prefix) as it:
        for n, (k, v) in enumerate(it):
            if args.limit and n >= args.limit:
                break
            print(f"{_escape(k)}\t{_escape(v)}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="strata", description="LSM-tree key-value store")
    parser.add_argument("--version", action="version", version=f"strata {__version__}")
    parser.add_argument(
        "-v",
        "--verbose",
        action="count",
        default=0,
        help="log background work (-vv for debug detail)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("serve", help="run a Redis-compatible server")
    p.add_argument("--dir", default="strata-data", help="database directory")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6380)
    _add_db_options(p)
    p.set_defaults(fn=cmd_serve)

    p = sub.add_parser("bench", help="run db_bench-style benchmarks")
    p.add_argument("--dir", help="database directory (default: a temporary directory)")
    p.add_argument("--num", type=int, default=100_000, help="number of keys (default 100000)")
    p.add_argument("--value-size", type=int, default=100)
    p.add_argument(
        "--benchmarks",
        default=bench.DEFAULT,
        help=f"comma-separated, from: {','.join(bench.BENCHMARKS)}",
    )
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--keep", action="store_true", help="keep the temporary database")
    _add_db_options(p)
    p.set_defaults(fn=cmd_bench)

    p = sub.add_parser("inspect", help="describe a database's levels and files (read-only)")
    p.add_argument("dir")
    p.add_argument("--tables", action="store_true", help="list every table")
    p.set_defaults(fn=cmd_inspect)

    p = sub.add_parser("sstdump", help="print the entries of a table file")
    p.add_argument("file")
    p.add_argument("--limit", type=int, default=0)
    p.set_defaults(fn=cmd_sstdump)

    p = sub.add_parser("get", help="print the value of a key")
    p.add_argument("dir")
    p.add_argument("key")
    p.set_defaults(fn=cmd_get)

    p = sub.add_parser("put", help="set a key (fsynced)")
    p.add_argument("dir")
    p.add_argument("key")
    p.add_argument("value")
    p.set_defaults(fn=cmd_put)

    p = sub.add_parser("delete", help="delete a key (fsynced)")
    p.add_argument("dir")
    p.add_argument("key")
    p.set_defaults(fn=cmd_delete)

    p = sub.add_parser("scan", help="print key/value pairs in order")
    p.add_argument("dir")
    p.add_argument("--start")
    p.add_argument("--end")
    p.add_argument("--prefix")
    p.add_argument("--limit", type=int, default=0)
    p.set_defaults(fn=cmd_scan)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    level = {0: logging.WARNING, 1: logging.INFO}.get(args.verbose, logging.DEBUG)
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        return int(args.fn(args))
    except (OSError, ValueError, StrataError) as e:
        print(f"strata: {e}", file=sys.stderr)
        return 1
