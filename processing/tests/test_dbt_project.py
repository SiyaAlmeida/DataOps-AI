"""dbt project parsing and opt-in database integration tests."""

import importlib
import json
import os
import shutil
from pathlib import Path
from subprocess import CompletedProcess

import pytest

dbt_runner = importlib.import_module("processing.dbt.run_dbt")


@pytest.mark.skipif(
    shutil.which("dbt") is None,
    reason="Install requirements-dbt.txt to run dbt parsing.",
)
def test_dbt_project_parses() -> None:
    dbt_runner.run_dbt("parse")

    target_path = Path(os.getenv("DBT_TARGET_PATH", dbt_runner.DBT_PROJECT / "target"))
    manifest_path = target_path / "manifest.json"
    assert manifest_path.is_file()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    model_count = sum(
        node.get("resource_type") == "model" for node in manifest["nodes"].values()
    )
    assert model_count == 15


def test_dbt_runner_raises_on_failed_command(monkeypatch) -> None:
    monkeypatch.setattr(
        dbt_runner.subprocess,
        "run",
        lambda *args, **kwargs: CompletedProcess(
            args[0], 2, stdout="", stderr="database unavailable"
        ),
    )

    with pytest.raises(RuntimeError, match="dbt parse exited with code 2"):
        dbt_runner.run_dbt("parse")


@pytest.mark.skipif(
    os.getenv("DBT_INTEGRATION_TESTS") != "1",
    reason="Set DBT_INTEGRATION_TESTS=1 with PostgreSQL and Spark Silver sources available.",
)
def test_dbt_compiles_builds_and_tests_warehouse() -> None:
    dbt_runner.run_dbt("debug")
    dbt_runner.run_dbt("compile")
    dbt_runner.run_dbt("run")
    dbt_runner.run_dbt("test")
