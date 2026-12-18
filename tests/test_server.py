from __future__ import annotations

import asyncio

import pytest

import strata
from strata import glob, resp
from strata.server import Server


class TestRespParser:
    def test_multibulk_fed_byte_by_byte(self) -> None:
        p = resp.RespParser()
        wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhe\r\nl\r\n"
        out = []
        for b in wire:
            p.feed(bytes([b]))
            cmd = p.next_command()
            if cmd is not None:
                out.append(cmd)
        assert out == [[b"SET", b"k", b"he\r\nl"]]

    def test_pipelined_and_inline_commands(self) -> None:
        p = resp.RespParser()
        p.feed(b"PING\r\n\r\n*1\r\n$4\r\nPING\r\nGET  key\n")
        assert [p.next_command() for _ in range(3)] == [[b"PING"], [b"PING"], [b"GET", b"key"]]
        assert p.next_command() is None

    @pytest.mark.parametrize(
        "wire",
        [
            b"*1\r\n:5\r\n",
            b"*x\r\n",
            b"*1\r\n$-5\r\n",
            b"*1\r\n$1\r\nabc\r\n",
            b"*1\r\n$99999999999\r\n",
        ],
    )
    def test_protocol_errors(self, wire: bytes) -> None:
        p = resp.RespParser()
        p.feed(wire)
        with pytest.raises(resp.ProtocolError):
            p.next_command()

    def test_encoders(self) -> None:
        assert resp.bulk(None) == b"$-1\r\n"
        assert resp.array([resp.integer(1), resp.bulk(b"a")]) == b"*2\r\n:1\r\n$1\r\na\r\n"
        assert resp.error("bad\r\nthing") == b"-bad  thing\r\n"


@pytest.mark.parametrize(
    "pattern,subject,expected",
    [
        (b"*", b"", True),
        (b"user:*", b"user:42", True),
        (b"user:*", b"usr:42", False),
        (b"h?llo", b"hello", True),
        (b"h?llo", b"hllo", False),
        (b"h[ae]llo", b"hallo", True),
        (b"h[^e]llo", b"hello", False),
        (b"h[a-c]llo", b"hbllo", True),
        (b"*a*b*c*", b"xxaxxbxxcxx", True),
        (b"*a*b*c*", b"xxaxxcxxbxx", False),
        (b"a\\*", b"a*", True),
        (b"a\\*", b"ab", False),
        (b"a" * 30 + b"*" * 10 + b"b", b"a" * 60, False),  # no exponential blow-up
    ],
)
def test_glob(pattern: bytes, subject: bytes, expected: bool) -> None:
    assert glob.match(pattern, subject) is expected


class Client:
    """A minimal RESP client for tests."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader, self.writer = reader, writer

    async def call(self, *args: bytes | str) -> object:
        parts = [a.encode() if isinstance(a, str) else a for a in args]
        self.writer.write(
            b"*%d\r\n" % len(parts) + b"".join(b"$%d\r\n%b\r\n" % (len(p), p) for p in parts)
        )
        await self.writer.drain()
        return await self.read_reply()

    async def read_reply(self) -> object:
        line = (await self.reader.readline())[:-2]
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            return RuntimeError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            return None if n < 0 else (await self.reader.readexactly(n + 2))[:-2]
        if kind == b"*":
            return [await self.read_reply() for _ in range(int(rest))]
        raise AssertionError(f"bad reply {line!r}")


def run_with_server(db: strata.DB, scenario) -> None:
    async def main() -> None:
        server = Server(db, "127.0.0.1", 0)
        host, port = await server.start()
        reader, writer = await asyncio.open_connection(host, port)
        try:
            await scenario(Client(reader, writer))
        finally:
            writer.close()
            await server.close()

    asyncio.run(main())


def test_string_commands(db: strata.DB) -> None:
    async def scenario(c: Client) -> None:
        assert await c.call("PING") == "PONG"
        assert await c.call("SET", "a", "1") == "OK"
        assert await c.call("GET", "a") == b"1"
        assert await c.call("GET", "missing") is None
        assert await c.call("MSET", "b", "2", "c", "3") == "OK"
        assert await c.call("MGET", "a", "b", "nope") == [b"1", b"2", None]
        assert await c.call("EXISTS", "a", "b", "nope") == 2
        assert await c.call("DEL", "a", "a", "nope") == 1
        assert await c.call("DBSIZE") == 2
        assert sorted(await c.call("KEYS", "*")) == [b"b", b"c"]  # type: ignore[type-var]
        assert isinstance(await c.call("SET", "a", "1", "EX", "10"), RuntimeError)
        assert isinstance(await c.call("NOPE"), RuntimeError)
        assert isinstance(await c.call("GET"), RuntimeError)
        info = await c.call("INFO")
        assert isinstance(info, bytes) and b"strata_version" in info

    run_with_server(db, scenario)
    assert db.get(b"b") == b"2"


def test_scan_cursor_walks_every_key(db: strata.DB) -> None:
    for i in range(237):
        db.put(b"user:%03d" % i, b"x")
        db.put(b"other:%03d" % i, b"y")

    async def scenario(c: Client) -> None:
        seen: list[bytes] = []
        cursor = b"0"
        rounds = 0
        while True:
            reply = await c.call("SCAN", cursor, "MATCH", "user:*", "COUNT", "50")
            assert isinstance(reply, list)
            cursor, keys = reply
            seen.extend(keys)
            rounds += 1
            if cursor == b"0":
                break
        assert seen == [b"user:%03d" % i for i in range(237)]
        assert rounds == 474 // 50 + 1
        assert isinstance(await c.call("SCAN", "12345"), RuntimeError)

    run_with_server(db, scenario)


def test_pipelining(db: strata.DB) -> None:
    async def scenario(c: Client) -> None:
        n = 200
        c.writer.write(
            b"".join(b"*3\r\n$3\r\nSET\r\n$4\r\nk%03d\r\n$1\r\nv\r\n" % i for i in range(n))
        )
        c.writer.write(b"*2\r\n$3\r\nGET\r\n$4\r\nk199\r\n")
        await c.writer.drain()
        replies = [await c.read_reply() for _ in range(n + 1)]
        assert replies == ["OK"] * n + [b"v"]

    run_with_server(db, scenario)


def test_unexpected_errors_become_error_replies(
    db: strata.DB, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken_put(key: bytes, value: bytes) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(db, "put", broken_put)

    async def scenario(c: Client) -> None:
        reply = await c.call("SET", "k", "v")
        assert isinstance(reply, RuntimeError) and "No space left" in str(reply)
        assert await c.call("PING") == "PONG"  # the connection survives

    run_with_server(db, scenario)
    assert "command SET failed" in caplog.text
