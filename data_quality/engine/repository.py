"""PostgreSQL persistence for quality history, observations, and issues."""

import hashlib
import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Engine, text

from data_quality.engine.models import QualityResult


def _json(value: Any) -> str:
    def convert(item: Any) -> str:
        if hasattr(item, "isoformat"):
            return item.isoformat()
        return str(item)

    return json.dumps(value, default=convert, separators=(",", ":"))


class QualityRepository:
    """Persist quality checks using transactional, parameterized SQL."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def latest_schema(self, dataset: str, layer: str) -> dict[str, Any] | None:
        with self.engine.connect() as connection:
            row = connection.execute(
                text(
                    "SELECT schema_definition FROM dataops.dataset_schema_snapshots "
                    "WHERE dataset_name = :dataset AND layer = :layer "
                    "ORDER BY captured_at DESC LIMIT 1"
                ),
                {"dataset": dataset, "layer": layer},
            ).scalar_one_or_none()
        if isinstance(row, str):
            return json.loads(row)
        return row

    def latest_volume(self, dataset: str, layer: str) -> float | None:
        with self.engine.connect() as connection:
            return connection.execute(
                text(
                    "SELECT metric_value FROM dataops.dataset_observations "
                    "WHERE dataset_name = :dataset AND layer = :layer "
                    "AND metric_name = 'volume.records' "
                    "ORDER BY observed_at DESC LIMIT 1"
                ),
                {"dataset": dataset, "layer": layer},
            ).scalar_one_or_none()

    def persist_run(
        self,
        *,
        dataset: str,
        layer: str,
        batch_id: UUID | None,
        pipeline_run_id: UUID | None,
        pipeline_execution_ref: str | None = None,
        started_at: datetime,
        results: list[QualityResult],
        observations: list[dict[str, Any]],
        schema: dict[str, str],
        error: str | None = None,
    ) -> UUID:
        run_id = uuid4()
        finished_at = datetime.now(UTC)
        evaluated = max((item.records_evaluated for item in results), default=0)
        failed = max((item.records_failed for item in results), default=0)
        passed = max(0, evaluated - failed)
        status = "error" if error else _run_status(results)
        fingerprint = hashlib.sha256(_json(schema).encode("utf-8")).hexdigest()

        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO dataops.quality_check_runs "
                    "(id, dataset_name, layer, batch_id, pipeline_run_id, status, "
                    "pipeline_execution_ref, records_evaluated, records_passed, records_failed, started_at, "
                    "finished_at, duration_seconds, error_detail, execution_context) "
                    "VALUES (:id, :dataset, :layer, :batch, :pipeline_run, :status, :execution_ref, "
                    ":evaluated, :passed, :failed, :started, :finished, "
                    "EXTRACT(EPOCH FROM (:finished - :started)), :error, "
                    "CAST(:context AS jsonb))"
                ),
                {
                    "id": run_id,
                    "dataset": dataset,
                    "layer": layer,
                    "batch": batch_id,
                    "pipeline_run": pipeline_run_id,
                    "execution_ref": pipeline_execution_ref,
                    "status": status,
                    "evaluated": evaluated,
                    "passed": passed,
                    "failed": failed,
                    "started": started_at,
                    "finished": finished_at,
                    "error": error,
                    "context": _json({"rule_count": len(results)}),
                },
            )
            for result in results:
                rule_config = {
                    "warning_threshold_pct": result.warning_threshold,
                    "failure_threshold_pct": result.failure_threshold,
                    **result.configuration,
                }
                connection.execute(
                    text(
                        "INSERT INTO dataops.quality_rules "
                        "(rule_key, dataset_name, rule_name, rule_type, severity, configuration) "
                        "VALUES (:key, :dataset, :name, :type, :severity, CAST(:config AS jsonb)) "
                        "ON CONFLICT (rule_key) DO UPDATE SET rule_name = EXCLUDED.rule_name, "
                        "rule_type = EXCLUDED.rule_type, severity = EXCLUDED.severity, "
                        "configuration = EXCLUDED.configuration, updated_at = now()"
                    ),
                    {
                        "key": result.rule_key,
                        "dataset": dataset,
                        "name": result.rule_name,
                        "type": result.rule_type,
                        "severity": result.severity,
                        "config": _json(rule_config),
                    },
                )
                connection.execute(
                    text(
                        "INSERT INTO dataops.quality_check_results "
                        "(id, check_run_id, rule_key, severity, status, records_evaluated, "
                        "records_passed, records_failed, failure_percentage, warning_threshold, "
                        "failure_threshold, metrics, sample_failures, error_detail, executed_at) "
                        "VALUES (:id, :run, :rule, :severity, :status, :evaluated, :passed, "
                        ":failed, :percentage, :warning, :failure, CAST(:metrics AS jsonb), "
                        "CAST(:samples AS jsonb), :error, :executed)"
                    ),
                    {
                        "id": uuid4(),
                        "run": run_id,
                        "rule": result.rule_key,
                        "severity": result.severity,
                        "status": result.status,
                        "evaluated": result.records_evaluated,
                        "passed": result.records_passed,
                        "failed": result.records_failed,
                        "percentage": result.failure_percentage,
                        "warning": result.warning_threshold,
                        "failure": result.failure_threshold,
                        "metrics": _json(result.metrics),
                        "samples": _json(result.sample_failures),
                        "error": result.error_detail,
                        "executed": result.executed_at,
                    },
                )
                if result.status in {"warning", "failed", "error"}:
                    self._upsert_issue(
                        connection,
                        run_id,
                        dataset,
                        layer,
                        batch_id,
                        pipeline_run_id,
                        pipeline_execution_ref,
                        result,
                    )

            for observation in observations:
                connection.execute(
                    text(
                        "INSERT INTO dataops.dataset_observations "
                        "(id, dataset_name, layer, batch_id, pipeline_run_id, metric_name, "
                        "metric_value, status, details) VALUES "
                        "(:id, :dataset, :layer, :batch, :pipeline_run, :metric, :value, "
                        ":status, CAST(:details AS jsonb))"
                    ),
                    {
                        "id": uuid4(),
                        "dataset": dataset,
                        "layer": layer,
                        "batch": batch_id,
                        "pipeline_run": pipeline_run_id,
                        "metric": observation["metric_name"],
                        "value": observation.get("metric_value"),
                        "status": observation["status"],
                        "details": _json(observation.get("details", {})),
                    },
                )
            if layer != "pipeline":
                connection.execute(
                    text(
                        "INSERT INTO dataops.dataset_schema_snapshots "
                        "(id, dataset_name, layer, batch_id, schema_fingerprint, schema_definition) "
                        "VALUES (:id, :dataset, :layer, :batch, :fingerprint, CAST(:schema AS jsonb)) "
                        "ON CONFLICT (dataset_name, layer, schema_fingerprint) DO NOTHING"
                    ),
                    {
                        "id": uuid4(),
                        "dataset": dataset,
                        "layer": layer,
                        "batch": batch_id,
                        "fingerprint": fingerprint,
                        "schema": _json(schema),
                    },
                )
        return run_id

    @staticmethod
    def _upsert_issue(
        connection: Any,
        run_id: UUID,
        dataset: str,
        layer: str,
        batch_id: UUID | None,
        pipeline_run_id: UUID | None,
        pipeline_execution_ref: str | None,
        result: QualityResult,
    ) -> None:
        fingerprint = hashlib.sha256(
            f"{dataset}|{layer}|{result.rule_key}".encode()
        ).hexdigest()
        detail = {
            "check_run_id": str(run_id),
            "rule_name": result.rule_name,
            "status": result.status,
            "records_evaluated": result.records_evaluated,
            "records_failed": result.records_failed,
            "failure_percentage": result.failure_percentage,
            "metrics": result.metrics,
            "sample_failures": result.sample_failures,
            "error_detail": result.error_detail,
        }
        connection.execute(
            text(
                "INSERT INTO dataops.quality_issues "
                "(id, fingerprint, dataset_name, layer, batch_id, pipeline_run_id, "
                "pipeline_execution_ref, rule_key, "
                "severity, issue_detail) VALUES (:id, :fingerprint, :dataset, :layer, :batch, "
                ":pipeline_run, :execution_ref, :rule, :severity, CAST(:detail AS jsonb)) "
                "ON CONFLICT (fingerprint) WHERE status IN ('open', 'acknowledged') "
                "DO UPDATE SET batch_id = EXCLUDED.batch_id, "
                "pipeline_run_id = EXCLUDED.pipeline_run_id, "
                "pipeline_execution_ref = EXCLUDED.pipeline_execution_ref, severity = EXCLUDED.severity, "
                "issue_detail = EXCLUDED.issue_detail, last_seen_at = now(), "
                "occurrence_count = dataops.quality_issues.occurrence_count + 1, updated_at = now()"
            ),
            {
                "id": uuid4(),
                "fingerprint": fingerprint,
                "dataset": dataset,
                "layer": layer,
                "batch": batch_id,
                "pipeline_run": pipeline_run_id,
                "execution_ref": pipeline_execution_ref,
                "rule": result.rule_key,
                "severity": result.severity,
                "detail": _json(detail),
            },
        )

    def update_issue(
        self, issue_id: UUID, status: str, notes: str | None = None
    ) -> None:
        if status not in {"open", "acknowledged", "resolved", "ignored"}:
            raise ValueError(f"Unsupported issue status: {status!r}.")
        with self.engine.begin() as connection:
            current = connection.execute(
                text(
                    "SELECT status FROM dataops.quality_issues "
                    "WHERE id = :id FOR UPDATE"
                ),
                {"id": issue_id},
            ).scalar_one_or_none()
            if current is None:
                raise LookupError(f"Quality issue {issue_id} does not exist.")
            allowed_transitions = {
                "open": {"open", "acknowledged", "resolved", "ignored"},
                "acknowledged": {"open", "acknowledged", "resolved", "ignored"},
                "resolved": {"open", "resolved"},
                "ignored": {"open", "ignored"},
            }
            if status not in allowed_transitions[current]:
                raise ValueError(
                    f"Cannot change issue status from {current!r} to {status!r}."
                )
            result = connection.execute(
                text(
                    "UPDATE dataops.quality_issues SET status = :status, "
                    "acknowledged_at = CASE WHEN :status = 'acknowledged' THEN now() "
                    "WHEN :status = 'open' THEN NULL ELSE acknowledged_at END, "
                    "resolved_at = CASE WHEN :status IN ('resolved', 'ignored') THEN now() "
                    "WHEN :status IN ('open', 'acknowledged') THEN NULL ELSE resolved_at END, "
                    "resolution_notes = :notes, updated_at = now() WHERE id = :id"
                ),
                {"id": issue_id, "status": status, "notes": notes},
            )
            if result.rowcount != 1:
                raise LookupError(f"Quality issue {issue_id} does not exist.")


def _run_status(results: list[QualityResult]) -> str:
    if any(item.status in {"failed", "error"} for item in results):
        return "failed"
    if any(item.status == "warning" for item in results):
        return "warning"
    return "passed"
