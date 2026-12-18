"""Exceptions raised by strata."""

from __future__ import annotations


class StrataError(Exception):
    """Base class for every error raised by strata."""


class CorruptionError(StrataError):
    """On-disk data failed validation: a bad checksum, a malformed record, or
    a structure that contradicts the format."""


class ClosedError(StrataError):
    """The database, snapshot or iterator has been closed."""


class LockError(StrataError):
    """Another process holds the database directory's lock."""


class BackgroundError(StrataError):
    """A background flush or compaction failed earlier.

    Writes fail with this error from then on, because the engine can no
    longer guarantee that new data will reach disk. Reads keep working.
    Reopen the database to recover.
    """
