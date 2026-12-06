"""Opt-in PostgreSQL persistence, issue deduplication, and lifecycle integration test."""

import os
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text


@pytest.mark.skipif(
    os.getenv("QUALITY_INTEGRATION_TESTS") != "1",
    reason="Set QUALITY_INTEGRATION_TESTS=1 with the project PostgreSQL service configured.",
)
def test_postgres_persists_results_and_deduplicates_open_issues(tmp_path: Path) -> None:
    from backend.app.database import engine
    from data_quality.engine.quality_engine import QualityEngine
    from data_quality.engine.repository import QualityRepository
    from scripts.init_database import initialize_database

    initialize_database()
    suffix = uuid4().hex
    dataset = f"quality_it_{suffix[:12]}"
    rule_key = f"{dataset}.required"
    rules_path = tmp_path / "rules.yml"
    rules_path.write_text(
        f"version: 1\ndatasets:\n  {dataset}:\n    rules:\n"
        f"      - id: {rule_key}\n"
        "        name: Required field\n"
        "        type: not_null\n"
        "        column: value\n"
        "        severity: critical\n",
        encoding="utf-8",
    )
    runner = QualityEngine(QualityRepository(engine), rules_path)
    try:
        first = runner.run(dataset, "silver", [{"value": None}], {})
        second = runner.run(dataset, "silver", [{"value": None}], {})
        with engine.connect() as connection:
            runs = connection.execute(
                text(
                    "SELECT count(*) FROM dataops.quality_check_runs WHERE dataset_name = :dataset"
                ),
                {"dataset": dataset},
            ).scalar_one()
            issue = (
                connection.execute(
                    text(
                        "SELECT id, occurrence_count FROM dataops.quality_issues "
                        "WHERE dataset_name = :dataset AND rule_key = :rule AND status = 'open'"
                    ),
                    {"dataset": dataset, "rule": rule_key},
                )
                .mappings()
                .one()
            )
            results = connection.execute(
                text(
                    "SELECT count(*) FROM dataops.quality_check_results r "
                    "JOIN dataops.quality_check_runs q ON q.id = r.check_run_id "
                    "WHERE q.dataset_name = :dataset AND r.rule_key = :rule"
                ),
                {"dataset": dataset, "rule": rule_key},
            ).scalar_one()

        assert first["status"] == second["status"] == "failed"
        assert runs == 2
        assert results == 2
        assert issue["occurrence_count"] == 2
        QualityRepository(engine).update_issue(issue["id"], "resolved", "confirmed")
        runner.run(dataset, "silver", [{"value": None}], {})
        with engine.connect() as connection:
            active_issues = connection.execute(
                text(
                    "SELECT count(*) FROM dataops.quality_issues "
                    "WHERE dataset_name = :dataset AND rule_key = :rule "
                    "AND status IN ('open', 'acknowledged')"
                ),
                {"dataset": dataset, "rule": rule_key},
            ).scalar_one()
        assert active_issues == 1
    finally:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "DELETE FROM dataops.quality_issues WHERE dataset_name = :dataset"
                ),
                {"dataset": dataset},
            )
            connection.execute(
                text(
                    "DELETE FROM dataops.quality_check_runs WHERE dataset_name = :dataset"
                ),
                {"dataset": dataset},
            )
            connection.execute(
                text(
                    "DELETE FROM dataops.dataset_observations WHERE dataset_name = :dataset"
                ),
                {"dataset": dataset},
            )
            connection.execute(
                text(
                    "DELETE FROM dataops.dataset_schema_snapshots WHERE dataset_name = :dataset"
                ),
                {"dataset": dataset},
            )
            connection.execute(
                text("DELETE FROM dataops.quality_rules WHERE dataset_name = :dataset"),
                {"dataset": dataset},
            )
