"""Internal key representation.

Every version of every key is an *entry*: a tuple ``(key, -seq, kind, value)``.

Storing the sequence number negated makes Python's native tuple ordering equal
to the engine's internal key order -- user key ascending, then newest version
first -- so ``sorted``, ``bisect`` and ``heapq.merge`` operate on entries
directly and run in C. Sequence numbers are unique, so comparisons never reach
``kind`` or ``value``.

Two kinds of *positions* are used to seek into sorted entries:

``(key,)``
    sorts before every version of ``key``.
``(key, -seq)``
    sorts before the newest version of ``key`` whose sequence number is
    ``<= seq`` -- the version a reader at snapshot ``seq`` should see.
"""

from __future__ import annotations

KIND_DELETE = 0
KIND_SET = 1

#: Largest sequence number; on disk a sequence number and kind share a uint64.
MAX_SEQ = (1 << 56) - 1

#: ``(user_key, -seq, kind, value)``. Values of deletions are ``b""``.
Entry = tuple[bytes, int, int, bytes]


def pack_trailer(seq: int, kind: int) -> int:
    """Pack a sequence number and kind into the on-disk uint64 trailer."""
    return seq << 8 | kind


def unpack_trailer(trailer: int) -> tuple[int, int]:
    """Inverse of :func:`pack_trailer`: returns ``(seq, kind)``."""
    return trailer >> 8, trailer & 0xFF


def kind_name(kind: int) -> str:
    return {KIND_SET: "SET", KIND_DELETE: "DEL"}.get(kind, f"KIND({kind})")


def format_entry(entry: Entry) -> str:
    """Render an entry for logs and debugging tools."""
    key, nseq, kind, _ = entry
    return f"{key!r}#{-nseq},{kind_name(kind)}"
