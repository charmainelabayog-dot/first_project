"""Durability and file-system primitives."""

from __future__ import annotations

import contextlib
import os
import sys
import threading

from strata.errors import LockError

#: Windows opens files in text mode unless told otherwise.
O_BINARY = getattr(os, "O_BINARY", 0)


def fsync_dir(path: str) -> None:
    """Make directory entries created, renamed or removed in ``path`` durable."""
    if sys.platform == "win32":
        return  # directories cannot be opened for syncing; NTFS journals metadata
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write(path: str, data: bytes) -> None:
    """Replace ``path`` with ``data``.

    After a crash the file holds either its previous contents or ``data``,
    never a mix: the bytes go to a temporary file that is synced and then
    renamed over the target, and the rename is made durable by syncing the
    directory.
    """
    tmp = path + ".tmp"
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.remove(tmp)
        raise
    fsync_dir(os.path.dirname(os.path.abspath(path)))


def write_all(fd: int, data: bytes) -> None:
    """Write all of ``data`` to ``fd``, retrying short writes."""
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        view = view[n:]


if hasattr(os, "pread"):

    def pread(fd: int, n: int, offset: int) -> bytes:
        """Read up to ``n`` bytes at ``offset`` without moving the file position."""
        return os.pread(fd, n, offset)

else:  # pragma: no cover - Windows
    _pread_lock = threading.Lock()

    def pread(fd: int, n: int, offset: int) -> bytes:
        with _pread_lock:
            os.lseek(fd, offset, os.SEEK_SET)
            return os.read(fd, n)


if sys.platform == "win32":  # pragma: no cover
    import msvcrt

    def _lock(fd: int) -> None:
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)

else:
    import fcntl

    def _lock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


class FileLock:
    """An exclusive advisory lock on a file, held until :meth:`release`.

    The lock belongs to the open file description, so a second ``FileLock`` on
    the same path fails even inside the same process.
    """

    def __init__(self, path: str) -> None:
        self._fd: int | None = os.open(path, os.O_RDWR | os.O_CREAT | O_BINARY, 0o644)
        try:
            _lock(self._fd)
        except OSError as e:
            os.close(self._fd)
            self._fd = None
            raise LockError(f"{path} is locked; is another process using the database?") from e

    def release(self) -> None:
        if self._fd is not None:
            os.close(self._fd)  # closing the descriptor drops the lock
            self._fd = None
