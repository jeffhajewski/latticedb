"""Tests for the zero-install Python CLI entrypoint (`latticedb` / `python -m latticedb`)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import latticedb


def test_run_cli_in_process(tmp_path: Path) -> None:
    db_path = tmp_path / "cli_test.ltdb"

    assert latticedb.run_cli(["create", str(db_path)]) == 0
    assert (
        latticedb.run_cli(
            [
                "exec",
                str(db_path),
                "--query=CREATE (m:Memory {key: 'cli.test', text: 'Zero-install Python CLI'})",
                "--format=json",
            ]
        )
        == 0
    )
    assert latticedb.run_cli(["check", str(db_path), "--format=json"]) == 0
    assert latticedb.run_cli(["version", "--unknown-flag"]) == 1

    with latticedb.Database(db_path, read_only=True) as db:
        rows = list(db.query("MATCH (m:Memory) RETURN m.text AS text"))
        assert len(rows) == 1
        assert rows[0]["text"] == "Zero-install Python CLI"


def test_python_module_cli_subprocess(tmp_path: Path) -> None:
    db_path = tmp_path / "module_cli.ltdb"
    assert latticedb.run_cli(["create", str(db_path)]) == 0

    src_dir = str(Path(__file__).resolve().parents[1] / "src")
    env = dict(os.environ)
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{src_dir}{os.pathsep}{existing}" if existing else src_dir

    proc = subprocess.run(
        [sys.executable, "-m", "latticedb", "info", str(db_path), "--format=json"],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    payload = json.loads(proc.stdout)
    assert payload["nodes"] == 0
    assert payload["edges"] == 0
