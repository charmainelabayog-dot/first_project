from __future__ import annotations

import pathlib

import pytest

from strata.errors import CorruptionError
from strata.wal import HEADER, WalWriter, replay

RECORDS = [bytes([65 + i % 26]) * (1 + i * 37 % 500) for i in range(20)]


def write_log(path: pathlib.Path, records: list[bytes]) -> pathlib.Path:
    w = WalWriter(str(path))
    for r in records:
        w.append(r)
    w.close()
    return path


def read_log(path: pathlib.Path):
    out: list[bytes] = []
    res = replay(str(path), out.append)
    return out, res


def test_round_trip(tmp_path: pathlib.Path) -> None:
    path = write_log(tmp_path / "1.log", RECORDS)
    out, res = read_log(path)
    assert out == RECORDS
    assert not res.torn_tail and res.records == len(RECORDS)
    assert res.valid_bytes == path.stat().st_size


def test_refuses_to_overwrite(tmp_path: pathlib.Path) -> None:
    path = write_log(tmp_path / "1.log", RECORDS[:1])
    with pytest.raises(FileExistsError):
        WalWriter(str(path))


def test_truncation_at_every_offset_of_the_last_record(tmp_path: pathlib.Path) -> None:
    """A crash can cut the final record anywhere; replay must return exactly
    the intact prefix and never fail."""
    data = write_log(tmp_path / "1.log", RECORDS[:5]).read_bytes()
    last_start = len(data) - HEADER.size - len(RECORDS[4])
    for cut in range(last_start, len(data)):
        p = tmp_path / "cut.log"
        p.write_bytes(data[:cut])
        out, res = read_log(p)
        assert out == RECORDS[:4], cut
        assert res.torn_tail == (cut > last_start)
        assert res.valid_bytes == last_start


def test_damaged_final_record_is_a_torn_write(tmp_path: pathlib.Path) -> None:
    path = write_log(tmp_path / "1.log", RECORDS[:3])
    data = bytearray(path.read_bytes())
    data[-1] ^= 0xFF
    path.write_bytes(bytes(data))
    out, res = read_log(path)
    assert out == RECORDS[:2] and res.torn_tail


def test_zero_filled_tail_is_a_torn_write(tmp_path: pathlib.Path) -> None:
    path = write_log(tmp_path / "1.log", RECORDS[:3])
    with open(path, "ab") as f:
        f.write(bytes(4096))
    out, res = read_log(path)
    assert out == RECORDS[:3] and res.torn_tail


def test_corruption_followed_by_data_is_an_error(tmp_path: pathlib.Path) -> None:
    path = write_log(tmp_path / "1.log", RECORDS[:10])
    data = bytearray(path.read_bytes())
    data[HEADER.size + len(RECORDS[0]) + HEADER.size] ^= 0x01  # inside record 2
    path.write_bytes(bytes(data))
    out: list[bytes] = []
    with pytest.raises(CorruptionError, match="offset"):
        replay(str(path), out.append)
    assert out == RECORDS[:1]


def test_empty_log(tmp_path: pathlib.Path) -> None:
    path = write_log(tmp_path / "1.log", [])
    assert read_log(path) == ([], replay(str(path), lambda p: None))
