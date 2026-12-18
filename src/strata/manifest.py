"""The manifest: the durable record of which tables are live.

The manifest is a small JSON document replaced atomically (write a temporary
file, fsync, rename, fsync the directory) every time the set of tables
changes. Rewriting it whole costs O(tables) per change, which is fine at the
table counts this engine targets; an append-only edit log is on the roadmap.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from typing import Any

from strata.errors import CorruptionError
from strata.fileio import atomic_write

MANIFEST_FILE = "MANIFEST"
FORMAT_VERSION = 1


@dataclass
class TableRecord:
    num: int
    size: int
    entries: int
    smallest: bytes
    smallest_seq: int
    largest: bytes
    largest_seq: int
    min_seq: int
    max_seq: int


@dataclass
class Manifest:
    next_file: int = 1
    last_seq: int = 0
    log_num: int = 0  # WAL files numbered below this are fully flushed
    levels: list[list[TableRecord]] = field(default_factory=list)
    compact_pointers: list[tuple[bytes, int] | None] = field(default_factory=list)


def _encode(m: Manifest) -> bytes:
    def table(t: TableRecord) -> dict[str, Any]:
        d = asdict(t)
        d["smallest"] = t.smallest.hex()
        d["largest"] = t.largest.hex()
        return d

    doc = {
        "format_version": FORMAT_VERSION,
        "next_file": m.next_file,
        "last_seq": m.last_seq,
        "log_num": m.log_num,
        "levels": [[table(t) for t in level] for level in m.levels],
        "compact_pointers": [None if p is None else [p[0].hex(), p[1]] for p in m.compact_pointers],
    }
    return (json.dumps(doc, indent=1) + "\n").encode()


def _decode(data: bytes) -> Manifest:
    try:
        doc = json.loads(data)
        if doc["format_version"] != FORMAT_VERSION:
            raise CorruptionError(f"unsupported manifest format version {doc['format_version']}")
        levels = [
            [
                TableRecord(
                    num=int(t["num"]),
                    size=int(t["size"]),
                    entries=int(t["entries"]),
                    smallest=bytes.fromhex(t["smallest"]),
                    smallest_seq=int(t["smallest_seq"]),
                    largest=bytes.fromhex(t["largest"]),
                    largest_seq=int(t["largest_seq"]),
                    min_seq=int(t["min_seq"]),
                    max_seq=int(t["max_seq"]),
                )
                for t in level
            ]
            for level in doc["levels"]
        ]
        pointers = [
            None if p is None else (bytes.fromhex(p[0]), int(p[1]))
            for p in doc.get("compact_pointers", [])
        ]
        return Manifest(
            next_file=int(doc["next_file"]),
            last_seq=int(doc["last_seq"]),
            log_num=int(doc["log_num"]),
            levels=levels,
            compact_pointers=pointers,
        )
    except CorruptionError:
        raise
    except (ValueError, KeyError, TypeError, IndexError) as e:
        raise CorruptionError(f"malformed manifest: {e!r}") from e


def read_manifest(directory: str) -> Manifest | None:
    """Load the manifest, or return None if the directory has none."""
    try:
        with open(os.path.join(directory, MANIFEST_FILE), "rb") as f:
            data = f.read()
    except FileNotFoundError:
        return None
    return _decode(data)


def write_manifest(directory: str, m: Manifest) -> None:
    atomic_write(os.path.join(directory, MANIFEST_FILE), _encode(m))
