"""The write-ahead log.

A log is a sequence of records::

    +-----------+-----------+------------------+
    | crc32 (4) | length (4)| payload (length) |
    +-----------+-----------+------------------+

Both integers are little-endian. The CRC covers the length field and the
payload, so a damaged length is caught too. Every committed batch is exactly
one record, which makes batches atomic across crashes.
"""

from __future__ import annotations

import os
import struct
import zlib
from collections.abc import Callable
from dataclasses import dataclass

from strata.errors import CorruptionError
from strata.fileio import O_BINARY, fsync_dir, write_all

HEADER = struct.Struct("<II")  # crc32, payload length
_LENGTH = struct.Struct("<I")
MAX_RECORD = 1 << 30


def _checksum(length_field: bytes, payload: bytes) -> int:
    return zlib.crc32(payload, zlib.crc32(length_field))


class WalWriter:
    """Appends records to a new log file."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._fd: int | None = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | O_BINARY, 0o644)
        self.size = 0
        try:
            # Make the directory entry durable, or a synced record could be
            # lost together with the file that holds it.
            fsync_dir(os.path.dirname(os.path.abspath(path)))
        except BaseException:
            self.close()
            raise

    def append(self, payload: bytes) -> None:
        """Write one record. Call :meth:`sync` to make it durable."""
        if len(payload) > MAX_RECORD:
            raise ValueError(f"record of {len(payload)} bytes exceeds the {MAX_RECORD} byte limit")
        if self._fd is None:
            raise ValueError("log is closed")
        length = _LENGTH.pack(len(payload))
        crc = _checksum(length, payload)
        write_all(self._fd, _LENGTH.pack(crc) + length + payload)
        self.size += HEADER.size + len(payload)

    def sync(self) -> None:
        if self._fd is not None:
            os.fsync(self._fd)

    def close(self) -> None:
        """Sync and close. Safe to call more than once."""
        if self._fd is None:
            return
        fd, self._fd = self._fd, None
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


@dataclass
class ReplayResult:
    records: int = 0
    valid_bytes: int = 0  # offset just past the last intact record
    torn_tail: bool = False  # trailing bytes were discarded as an incomplete write


def replay(path: str, fn: Callable[[bytes], None]) -> ReplayResult:
    """Call ``fn`` with the payload of every intact record, in order.

    A crash can leave the end of a log half-written: a truncated header, a
    record running past end of file, a final record with a bad checksum, or a
    zero-filled tail. These count as the end of the log and set
    ``torn_tail``. A checksum failure followed by more non-zero data is real
    corruption and raises :class:`CorruptionError`, because skipping it could
    silently drop acknowledged writes.
    """
    with open(path, "rb") as f:
        data = f.read()
    res = ReplayResult()
    size, off = len(data), 0
    while off < size:
        if size - off < HEADER.size:
            res.torn_tail = True
            break
        crc, n = HEADER.unpack_from(data, off)
        end = off + HEADER.size + n
        if end > size:
            res.torn_tail = True
            break
        payload = data[off + HEADER.size : end]
        if _checksum(data[off + 4 : off + 8], payload) != crc:
            if end == size or not data[off:].strip(b"\x00"):
                res.torn_tail = True
                break
            raise CorruptionError(
                f"{os.path.basename(path)}: checksum mismatch in record at offset {off}"
            )
        fn(payload)
        off = end
        res.records += 1
        res.valid_bytes = off
    return res
