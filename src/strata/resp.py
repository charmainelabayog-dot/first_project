"""RESP2, the Redis wire protocol: an incremental request parser and reply
encoders.

Requests are arrays of bulk strings (``*2\\r\\n$3\\r\\nGET\\r\\n$1\\r\\nk\\r\\n``)
or, for humans at a telnet prompt, whitespace-separated "inline" commands.
"""

from __future__ import annotations

MAX_LINE = 64 * 1024


class ProtocolError(Exception):
    """The client sent bytes that are not valid RESP."""


class RespParser:
    """Parses commands out of a byte stream fed in arbitrary chunks."""

    def __init__(self, max_bulk_len: int = 64 * 1024 * 1024, max_args: int = 1024 * 1024) -> None:
        self._buf = bytearray()
        self._pos = 0
        self.max_bulk_len = max_bulk_len
        self.max_args = max_args

    def feed(self, data: bytes) -> None:
        self._buf += data

    def _line_end(self, start: int) -> int:
        """Index of the CRLF ending the line at ``start``, or -1 if the line is
        not complete yet."""
        end = self._buf.find(b"\r\n", start)
        if end < 0 and len(self._buf) - start > MAX_LINE:
            raise ProtocolError("line too long")
        if end - start > MAX_LINE:
            raise ProtocolError("line too long")
        return end

    def _int(self, start: int, end: int, what: str) -> int:
        try:
            return int(self._buf[start:end])
        except ValueError:
            raise ProtocolError(f"invalid {what}") from None

    def _consume(self, pos: int) -> None:
        self._pos = pos
        if pos > 64 * 1024 or pos == len(self._buf):
            del self._buf[:pos]
            self._pos = 0

    def next_command(self) -> list[bytes] | None:
        """Return the next complete command, or None if more input is needed."""
        buf = self._buf
        while self._pos < len(buf):
            pos = self._pos
            if buf[pos] != ord("*"):
                end = buf.find(b"\n", pos)
                if end < 0:
                    if len(buf) - pos > MAX_LINE:
                        raise ProtocolError("inline command too long")
                    return None
                line = bytes(buf[pos:end])
                self._consume(end + 1)
                args = line.split()
                if args:
                    return args
                continue  # blank line
            end = self._line_end(pos)
            if end < 0:
                return None
            count = self._int(pos + 1, end, "multibulk length")
            p = end + 2
            if count <= 0:
                self._consume(p)
                continue
            if count > self.max_args:
                raise ProtocolError("too many arguments")
            args = []
            for _ in range(count):
                if p >= len(buf):
                    return None
                if buf[p] != ord("$"):
                    raise ProtocolError(f"expected '$', got {chr(buf[p])!r}")
                end = self._line_end(p)
                if end < 0:
                    return None
                n = self._int(p + 1, end, "bulk length")
                if n < 0 or n > self.max_bulk_len:
                    raise ProtocolError("invalid bulk length")
                start = end + 2
                if start + n + 2 > len(buf):
                    return None
                if buf[start + n : start + n + 2] != b"\r\n":
                    raise ProtocolError("bulk string not terminated by CRLF")
                args.append(bytes(buf[start : start + n]))
                p = start + n + 2
            self._consume(p)
            return args
        return None


def simple(s: str) -> bytes:
    return b"+" + s.encode() + b"\r\n"


def error(msg: str) -> bytes:
    return b"-" + msg.replace("\r", " ").replace("\n", " ").encode() + b"\r\n"


def integer(n: int) -> bytes:
    return b":%d\r\n" % n


def bulk(b: bytes | None) -> bytes:
    if b is None:
        return b"$-1\r\n"
    return b"$%d\r\n%b\r\n" % (len(b), b)


def array(items: list[bytes]) -> bytes:
    """Encode an array whose elements are already-encoded replies."""
    return b"*%d\r\n" % len(items) + b"".join(items)


OK = simple("OK")
