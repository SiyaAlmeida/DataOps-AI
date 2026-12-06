"""Observe Airflow execution history using explicit thresholds."""

import os
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import Engine, text

from data_quality.engine.models import QualityResult
from data_quality.engine.repository import QualityRepository
from data_quality.integrations.notifications import notify


def monitor_pipeline(
    engine: Engine,
    pipeline_execution_ref: str | None = None,
) -> dict[str, Any]:
    lookback_hours = int(os.getenv("OBS_PIPELINE_LOOKBACK_HOURS", "24"))
    failure_threshold = float(os.getenv("OBS_PIPELINE_FAILURE_RATE_PCT", "5"))
    long_task_seconds = int(os.getenv("OBS_PIPELINE_LONG_TASK_SECONDS", "3600"))
    with engine.connect() as connection:
        counts = (
            connection.execute(
                text(
                    "SELECT count(*) AS attempts, "
                    "count(*) FILTER (WHERE status = 'failed') AS failed, "
                    "count(*) FILTER (WHERE status = 'succeeded') AS succeeded, "
                    "count(*) FILTER (WHERE status = 'running' AND started_at < "
                    "now() - (:long_seconds * interval '1 second')) AS long_running, "
                    "coalesce(sum(retry_count), 0) AS retries, "
                    "coalesce(max(duration_seconds), 0) AS max_duration_seconds, "
                    "max(finished_at) FILTER (WHERE status = 'succeeded') AS last_successful_at "
                    "FROM dataops.airflow_task_executions "
                    "WHERE started_at >= now() - (:hours * interval '1 hour')"
                ),
                {"hours": lookback_hours, "long_seconds": long_task_seconds},
            )
            .mappings()
            .one()
        )
    attempts = int(counts["attempts"])
    failed = int(counts["failed"])
    succeeded = int(counts["succeeded"])
    rate = (failed / attempts * 100) if attempts else 0.0
    success_rate = (succeeded / attempts * 100) if attempts else 0.0
    status = (
        "failed"
        if rate > failure_threshold or counts["long_running"]
        else ("warning" if failed or counts["retries"] else "passed")
    )
    result = QualityResult(
        rule_key="pipeline.execution_health",
        rule_name="Pipeline executions meet the configured reliability objectives",
        rule_type="pipeline_health",
        severity="high",
        status=status,
        records_evaluated=attempts,
        records_passed=max(0, attempts - failed),
        records_failed=failed + int(counts["long_running"]),
        failure_percentage=rate,
        warning_threshold=0,
        failure_threshold=failure_threshold,
        metrics={
            "lookback_hours": lookback_hours,
            "attempts": attempts,
            "succeeded": succeeded,
            "failed": failed,
            "success_rate_pct": success_rate,
            "failure_rate_pct": rate,
            "retries": int(counts["retries"]),
            "long_running": int(counts["long_running"]),
            "max_duration_seconds": float(counts["max_duration_seconds"]),
            "last_successful_at": (
                counts["last_successful_at"].isoformat()
                if counts["last_successful_at"]
                else None
            ),
        },
        sample_failures=[],
    )
    now = datetime.now(UTC)
    observations = [
        {
            "metric_name": "pipeline.failure_rate_pct",
            "metric_value": rate,
            "status": "critical"
            if status == "failed"
            else "warning"
            if status == "warning"
            else "ok",
            "details": result.metrics,
        },
        {
            "metric_name": "pipeline.retry_count",
            "metric_value": float(counts["retries"]),
            "status": "warning" if counts["retries"] else "ok",
            "details": {"lookback_hours": lookback_hours},
        },
        {
            "metric_name": "pipeline.max_duration_seconds",
            "metric_value": float(counts["max_duration_seconds"]),
            "status": "critical" if counts["long_running"] else "ok",
            "details": {"long_running_count": int(counts["long_running"])},
        },
    ]
    run_id = QualityRepository(engine).persist_run(
        dataset="__pipeline__",
        layer="pipeline",
        batch_id=None,
        pipeline_run_id=None,
        pipeline_execution_ref=pipeline_execution_ref,
        started_at=now - timedelta(hours=lookback_hours),
        results=[result],
        observations=observations,
        schema={},
    )
    if status in {"failed", "warning"}:
        notify(
            {
                "title": "Pipeline observability alert",
                "run_id": str(run_id),
                "status": status,
                "metrics": result.metrics,
            }
        )
    return {"run_id": str(run_id), "status": status, **result.metrics}
