from __future__ import annotations

import pathlib

import pytest

import strata
from strata.cli import main


def test_put_get_scan_delete(db_path: str, capsysbinary: pytest.CaptureFixture[bytes]) -> None:
    assert main(["put", db_path, "greeting", "hello"]) == 0
    assert main(["put", db_path, "name", "strata"]) == 0
    assert main(["get", db_path, "greeting"]) == 0
    assert capsysbinary.readouterr().out == b"hello\n"
    assert main(["scan", db_path]) == 0
    assert capsysbinary.readouterr().out == b"greeting\thello\nname\tstrata\n"
    assert main(["delete", db_path, "greeting"]) == 0
    assert main(["get", db_path, "greeting"]) == 1


def test_inspect_and_sstdump(
    db_path: str, tiny: strata.Options, capsys: pytest.CaptureFixture[str]
) -> None:
    with strata.open(db_path, tiny) as db:
        for i in range(2000):
            db.put(b"key%05d" % i, b"v" * 40)
        db.wait_for_compactions()
    assert main(["inspect", db_path, "--tables"]) == 0
    out = capsys.readouterr().out
    assert "L1" in out and ".sst" in out
    table = sorted(pathlib.Path(db_path).glob("*.sst"))[0]
    assert main(["sstdump", str(table), "--limit", "3"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert "data blocks" in lines[0] and "#" in lines[1] and lines[-1] == "..."


def test_inspect_rejects_non_database(tmp_path: pathlib.Path) -> None:
    assert main(["inspect", str(tmp_path)]) == 1


def test_bench_runs(capsys: pytest.CaptureFixture[str]) -> None:
    assert (
        main(["bench", "--num", "2000", "--benchmarks", "fillseq,readrandom,readseq,compact"]) == 0
    )
    out = capsys.readouterr().out
    assert "fillseq" in out and "readrandom" in out and "write amplification" in out


def test_read_commands_do_not_create_a_database(tmp_path: pathlib.Path) -> None:
    missing = tmp_path / "typo"
    assert main(["get", str(missing), "k"]) == 1
    assert main(["scan", str(missing)]) == 1
    assert not missing.exists()
