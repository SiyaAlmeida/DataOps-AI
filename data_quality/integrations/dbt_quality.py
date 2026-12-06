"""Convert the existing dbt test artifact into quality history without rerunning tests."""

import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from dotenv import load_dotenv
from sqlalchemy import Engine

from data_quality.engine.models import QualityResult
from data_quality.engine.repository import QualityRepository


def persist_dbt_test_results(
    engine: Engine,
    batch_id: UUID | None = None,
    pipeline_execution_ref: str | None = None,
) -> dict[str, Any]:
    project_dir = Path(__file__).resolve().parents[2] / "processing" / "dbt"
    load_dotenv(project_dir.parents[1] / ".env")
    target_path = Path(os.getenv("DBT_TARGET_PATH", project_dir / "target"))
    if not target_path.is_absolute():
        target_path = project_dir / target_path
    artifact_path = target_path / "run_results.json"
    if not artifact_path.is_file():
        raise FileNotFoundError(
            f"dbt run_results.json not found at {artifact_path}; run dbt test before collecting results."
        )
    artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    results = [
        _quality_result(item) for item in artifact.get("results", []) if _is_test(item)
    ]
    if not results:
        raise ValueError("dbt run_results.json contains no test results.")
    run_id = QualityRepository(engine).persist_run(
        dataset="__dbt__",
        layer="gold",
        batch_id=batch_id,
        pipeline_run_id=None,
        pipeline_execution_ref=pipeline_execution_ref,
        started_at=datetime.now(UTC),
        results=results,
        observations=[],
        schema={},
    )
    return {
        "quality_run_id": str(run_id),
        "tests": len(results),
        "failed": sum(result.records_failed for result in results),
        "status": "failed"
        if any(result.status == "failed" for result in results)
        else "passed",
    }


def _is_test(item: dict[str, Any]) -> bool:
    return str(
        item.get("unique_id", item.get("node", {}).get("unique_id", ""))
    ).startswith("test.")


def _quality_result(item: dict[str, Any]) -> QualityResult:
    node = item.get("node", {})
    unique_id = str(item.get("unique_id") or node.get("unique_id") or "unknown")
    test_name = str(node.get("name") or unique_id)
    status_text = str(item.get("status", "error")).lower()
    severity_text = str(node.get("config", {}).get("severity", "error")).lower()
    status = (
        "passed"
        if status_text in {"pass", "success"}
        else "warning"
        if severity_text == "warn" and status_text in {"fail", "warn"}
        else "warning"
        if status_text == "skipped"
        else "failed"
        if status_text in {"fail", "error"}
        else "error"
    )
    failures = int(item.get("failures") or 0)
    evaluated = int(
        item.get("adapter_response", {}).get("rows_affected") or failures or 0
    )
    failed = failures if status in {"failed", "warning"} else 0
    rule_key = "dbt.test." + hashlib.sha256(unique_id.encode("utf-8")).hexdigest()[:32]
    return QualityResult(
        rule_key=rule_key,
        rule_name=f"dbt: {test_name}",
        rule_type="dbt_test",
        severity="medium" if severity_text == "warn" else "high",
        status=status,
        records_evaluated=evaluated,
        records_passed=max(0, evaluated - failed),
        records_failed=failed,
        failure_percentage=(failed / evaluated * 100) if evaluated else 0.0,
        warning_threshold=0,
        failure_threshold=0,
        metrics={
            "dbt_unique_id": unique_id,
            "execution_time": item.get("execution_time"),
            "message": item.get("message"),
        },
        sample_failures=[],
    )
