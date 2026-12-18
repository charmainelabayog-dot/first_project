"""A Redis-compatible (RESP2) network server backed by a strata database.

Any Redis client can talk to it: ``redis-cli -p 6380``, redis-py, go-redis.
It implements the string commands that map onto an ordered key-value store
(GET, SET, MGET, MSET, DEL, EXISTS, SCAN, KEYS, DBSIZE) plus the connection
and introspection commands clients send on their own.

Reads run on the event loop. Writes run on one worker thread, so a write
stalled on compaction back-pressure never blocks readers, and server-side
read-modify-write commands (DEL's count) are atomic with respect to other
clients.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import platform
import time
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from strata import __version__, glob, resp
from strata.batch import WriteBatch
from strata.db import DB
from strata.errors import StrataError
from strata.metrics import human_bytes

log = logging.getLogger("strata.server")

Handler = Callable[["Server", list[bytes]], bytes]


@dataclass(frozen=True)
class Command:
    handler: Handler
    arity: int  # like Redis: exact if positive, minimum if negative; counts the name
    write: bool = False


COMMANDS: dict[bytes, Command] = {}


def command(name: str, arity: int, *, write: bool = False) -> Callable[[Handler], Handler]:
    def register(fn: Handler) -> Handler:
        COMMANDS[name.encode()] = Command(fn, arity, write)
        return fn

    return register


class Server:
    def __init__(
        self,
        db: DB,
        host: str = "127.0.0.1",
        port: int = 6380,
        *,
        max_scan_cursors: int = 4096,
        max_bulk_len: int = 64 * 1024 * 1024,
    ) -> None:
        self.db = db
        self.host = host
        self.port = port
        self.max_bulk_len = max_bulk_len
        self._writer_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="strata-write")
        self._server: asyncio.base_events.Server | None = None
        self._clients: set[asyncio.StreamWriter] = set()
        # SCAN cursor id -> key to resume from. Clients parse cursors as
        # integers, so keys cannot be the cursor itself.
        self._cursors: OrderedDict[int, bytes] = OrderedDict()
        self._max_cursors = max_scan_cursors
        self._next_cursor = 1
        self._started = time.monotonic()
        self.connections_received = 0
        self.commands_processed = 0

    async def start(self) -> tuple[str, int]:
        """Start listening; returns the bound address (useful with port 0)."""
        self._server = await asyncio.start_server(self._handle, self.host, self.port)
        sock = self._server.sockets[0].getsockname()
        self.host, self.port = sock[0], sock[1]
        log.info("listening on %s:%d", self.host, self.port)
        return self.host, self.port

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        await self._server.serve_forever()

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            for w in list(self._clients):
                w.close()
            await self._server.wait_closed()
        self._writer_pool.shutdown(wait=True)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections_received += 1
        self._clients.add(writer)
        parser = resp.RespParser(max_bulk_len=self.max_bulk_len)
        try:
            while True:
                data = await reader.read(64 * 1024)
                if not data:
                    return
                parser.feed(data)
                replies: list[bytes] = []
                while True:
                    try:
                        args = parser.next_command()
                    except resp.ProtocolError as e:
                        replies.append(resp.error(f"ERR Protocol error: {e}"))
                        writer.write(b"".join(replies))
                        await writer.drain()
                        return
                    if args is None:
                        break
                    reply = await self.execute(args)
                    replies.append(reply)
                    if args[0].upper() == b"QUIT":
                        writer.write(b"".join(replies))
                        await writer.drain()
                        return
                # Replies to pipelined commands go out together.
                if replies:
                    writer.write(b"".join(replies))
                    await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self._clients.discard(writer)
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def execute(self, args: list[bytes]) -> bytes:
        """Run one command and return its encoded reply."""
        self.commands_processed += 1
        name = args[0].upper()
        cmd = COMMANDS.get(name)
        if cmd is None:
            shown = name.decode("utf-8", "replace")[:64]
            return resp.error(f"ERR unknown command '{shown}'")
        if (cmd.arity > 0 and len(args) != cmd.arity) or (cmd.arity < 0 and len(args) < -cmd.arity):
            return resp.error(
                f"ERR wrong number of arguments for '{name.decode().lower()}' command"
            )
        try:
            if cmd.write:
                loop = asyncio.get_running_loop()
                return await loop.run_in_executor(self._writer_pool, cmd.handler, self, args)
            return cmd.handler(self, args)
        except StrataError as e:
            return resp.error(f"ERR {e}")
        except Exception as e:  # e.g. OSError from the disk: report it, keep serving
            log.exception("command %s failed", name.decode("utf-8", "replace"))
            return resp.error(f"ERR internal error: {type(e).__name__}: {e}")

    def _new_cursor(self, key: bytes) -> int:
        cid = self._next_cursor
        self._next_cursor += 1
        self._cursors[cid] = key
        while len(self._cursors) > self._max_cursors:
            self._cursors.popitem(last=False)
        return cid


def _parse_int(b: bytes) -> int | None:
    try:
        return int(b)
    except ValueError:
        return None


# --------------------------------------------------------------------- commands


@command("PING", -1)
def _ping(s: Server, args: list[bytes]) -> bytes:
    if len(args) > 2:
        return resp.error("ERR wrong number of arguments for 'ping' command")
    return resp.bulk(args[1]) if len(args) == 2 else resp.simple("PONG")


@command("ECHO", 2)
def _echo(s: Server, args: list[bytes]) -> bytes:
    return resp.bulk(args[1])


@command("QUIT", -1)
def _quit(s: Server, args: list[bytes]) -> bytes:
    return resp.OK


@command("SELECT", 2)
def _select(s: Server, args: list[bytes]) -> bytes:
    return resp.OK if args[1] == b"0" else resp.error("ERR DB index is out of range")


@command("CLIENT", -2)
def _client(s: Server, args: list[bytes]) -> bytes:
    # Clients send CLIENT SETNAME / SETINFO on connect; accept and ignore them.
    if args[1].upper() in (b"SETNAME", b"SETINFO"):
        return resp.OK
    return resp.error("ERR unsupported CLIENT subcommand")


@command("COMMAND", -1)
def _command(s: Server, args: list[bytes]) -> bytes:
    # redis-cli asks for command docs on startup; an empty reply is valid.
    return resp.array([])


@command("GET", 2)
def _get(s: Server, args: list[bytes]) -> bytes:
    return resp.bulk(s.db.get(args[1]))


@command("MGET", -2)
def _mget(s: Server, args: list[bytes]) -> bytes:
    with s.db.snapshot() as snap:
        return resp.array([resp.bulk(snap.get(k)) for k in args[1:]])


@command("EXISTS", -2)
def _exists(s: Server, args: list[bytes]) -> bytes:
    return resp.integer(sum(s.db.get(k) is not None for k in args[1:]))


@command("SET", -3, write=True)
def _set(s: Server, args: list[bytes]) -> bytes:
    if len(args) != 3:
        return resp.error("ERR SET options (EX, PX, NX, XX, ...) are not supported")
    s.db.put(args[1], args[2])
    return resp.OK


@command("MSET", -3, write=True)
def _mset(s: Server, args: list[bytes]) -> bytes:
    if len(args) % 2 != 1:
        return resp.error("ERR wrong number of arguments for 'mset' command")
    batch = WriteBatch()
    for i in range(1, len(args), 2):
        batch.put(args[i], args[i + 1])
    s.db.write(batch)
    return resp.OK


@command("DEL", -2, write=True)
def _del(s: Server, args: list[bytes]) -> bytes:
    batch = WriteBatch()
    removed = 0
    for key in set(args[1:]):
        if s.db.get(key) is not None:
            removed += 1
            batch.delete(key)
    s.db.write(batch)
    return resp.integer(removed)


@command("SCAN", -2)
def _scan(s: Server, args: list[bytes]) -> bytes:
    cursor = _parse_int(args[1])
    if cursor is None or cursor < 0:
        return resp.error("ERR invalid cursor")
    pattern: bytes | None = None
    count = 10
    i = 2
    while i < len(args):
        opt = args[i].upper()
        if i + 1 >= len(args):
            return resp.error("ERR syntax error")
        if opt == b"MATCH":
            pattern = args[i + 1]
        elif opt == b"COUNT":
            n = _parse_int(args[i + 1])
            if n is None or n < 1:
                return resp.error("ERR value is out of range, must be positive")
            count = n
        elif opt == b"TYPE":
            if args[i + 1].lower() != b"string":
                return resp.array([resp.bulk(b"0"), resp.array([])])
        else:
            return resp.error("ERR syntax error")
        i += 2
    start: bytes | None = None
    if cursor != 0:
        start = s._cursors.pop(cursor, None)
        if start is None:
            return resp.error("ERR invalid or expired cursor")
    keys: list[bytes] = []
    next_cursor = 0
    with s.db.scan(start) as it:
        for examined, (key, _) in enumerate(it):
            if examined == count:
                next_cursor = s._new_cursor(key)
                break
            if pattern is None or glob.match(pattern, key):
                keys.append(key)
    return resp.array([resp.bulk(b"%d" % next_cursor), resp.array([resp.bulk(k) for k in keys])])


@command("KEYS", 2)
def _keys(s: Server, args: list[bytes]) -> bytes:
    pattern = args[1]
    with s.db.scan() as it:
        return resp.array([resp.bulk(k) for k, _ in it if glob.match(pattern, k)])


@command("DBSIZE", 1)
def _dbsize(s: Server, args: list[bytes]) -> bytes:
    with s.db.scan(fill_cache=False) as it:
        return resp.integer(sum(1 for _ in it))


@command("INFO", -1)
def _info(s: Server, args: list[bytes]) -> bytes:
    m = s.db.metrics()
    lines = [
        "# Server",
        f"strata_version:{__version__}",
        f"python_version:{platform.python_version()}",
        f"uptime_in_seconds:{int(time.monotonic() - s._started)}",
        f"tcp_port:{s.port}",
        "",
        "# Clients",
        f"connected_clients:{len(s._clients)}",
        "",
        "# Stats",
        f"total_connections_received:{s.connections_received}",
        f"total_commands_processed:{s.commands_processed}",
        "",
        "# Storage",
        f"last_seq:{m.last_seq}",
        f"memtable_bytes:{m.memtable_size}",
        f"table_bytes:{m.total_table_bytes}",
        f"table_size_human:{human_bytes(m.total_table_bytes)}",
        f"flushes:{m.flushes}",
        f"compactions:{m.compactions}",
        f"write_stalls:{m.write_stalls}",
        f"write_amplification:{m.write_amplification:.2f}",
        f"block_cache_hits:{m.cache_hits}",
        f"block_cache_misses:{m.cache_misses}",
    ]
    lines += [f"level{i}:files={lv.files},bytes={lv.size}" for i, lv in enumerate(m.levels)]
    return resp.bulk(("\r\n".join(lines) + "\r\n").encode())
