"""Assertions shared by several test modules."""

from __future__ import annotations

import pathlib

from strata.manifest import read_manifest


def assert_tables_match_manifest(path: str) -> None:
    """Every table file on disk is listed in the manifest, and vice versa."""
    manifest = read_manifest(path)
    listed = {t.num for level in manifest.levels for t in level} if manifest else set()
    on_disk = {int(p.stem) for p in pathlib.Path(path).glob("*.sst")}
    assert on_disk == listed, f"unlisted: {on_disk - listed}, missing: {listed - on_disk}"
