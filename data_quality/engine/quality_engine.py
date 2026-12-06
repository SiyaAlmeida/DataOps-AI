"""Configurable rule evaluation and historical persistence."""

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import yaml

from data_quality.engine.models import QualityResult, build_result
from data_quality.engine.observability import observe
from data_quality.engine.repository import QualityRepository
from data_quality.engine.rule_executor import execute_rule

DEFAULT_RULES_PATH = (
    Path(__file__).resolve().parents[1] / "configurations" / "rules.yml"
)


def load_rule_config(path: str | Path | None = None) -> dict[str, Any]:
    config_path = Path(path or os.getenv("QUALITY_RULES_FILE") or DEFAULT_RULES_PATH)
    parsed = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict) or parsed.get("version") != 1:
        raise ValueError(f"Unsupported quality rules configuration: {config_path}")
    return parsed


class QualityEngine:
    """Run configured rule checks, observations, and persist the full run."""

    def __init__(
        self,
        repository: QualityRepository,
        rules_path: str | Path | None = None,
    ) -> None:
        self.repository = repository
        self.datasets = load_rule_config(rules_path).get("datasets", {})

    def run(
        self,
        dataset: str,
        layer: str,
        records: list[dict[str, Any]],
        related_records: dict[str, list[dict[str, Any]]],
        batch_id: UUID | None = None,
        pipeline_run_id: UUID | None = None,
        pipeline_execution_ref: str | None = None,
        extra_results: list[QualityResult] | None = None,
    ) -> dict[str, Any]:
        if layer not in {"source", "bronze", "silver", "gold"}:
            raise ValueError(f"Unsupported quality layer: {layer!r}.")
        if dataset not in self.datasets:
            raise ValueError(
                f"No quality rules are configured for dataset {dataset!r}."
            )
        started = datetime.now(UTC)
        rules = [
            rule
            for rule in self.datasets[dataset].get("rules", [])
            if rule.get("enabled", True)
        ]
        results: list[QualityResult] = []
        try:
            results.extend(
                execute_rule(rule, records, related_records)
                for rule in rules
                if layer in rule.get("layers", ["source", "bronze", "silver", "gold"])
            )
            if layer == "bronze":
                rejected = [
                    index
                    for index, row in enumerate(records)
                    if (row.get("_metadata") or {}).get("source_rejection_reason")
                ]
                if rejected:
                    results.append(
                        build_result(
                            {
                                "id": f"{dataset}.ingestion.source_rejections",
                                "name": "Source connector rejected records are visible",
                                "type": "source_rejections",
                                "severity": "high",
                                "warning_threshold_pct": 0,
                                "failure_threshold_pct": 0,
                            },
                            len(records),
                            [
                                {
                                    "row": index + 1,
                                    "reason": "source connector marked record rejected",
                                }
                                for index in rejected[:10]
                            ],
                            {"failed_records": len(rejected)},
                        )
                    )
            results.extend(extra_results or [])
            previous_schema = self.repository.latest_schema(dataset, layer)
            previous_volume = self.repository.latest_volume(dataset, layer)
            observed, observations, schema = observe(
                dataset, layer, records, previous_schema, previous_volume
            )
            results.extend(observed)
            run_id = self.repository.persist_run(
                dataset=dataset,
                layer=layer,
                batch_id=batch_id,
                pipeline_run_id=pipeline_run_id,
                pipeline_execution_ref=pipeline_execution_ref,
                started_at=started,
                results=results,
                observations=observations,
                schema=schema,
            )
        except Exception as exc:
            try:
                self.repository.persist_run(
                    dataset=dataset,
                    layer=layer,
                    batch_id=batch_id,
                    pipeline_run_id=pipeline_run_id,
                    pipeline_execution_ref=pipeline_execution_ref,
                    started_at=started,
                    results=results,
                    observations=[],
                    schema={},
                    error=f"{type(exc).__name__}: {exc}",
                )
            except Exception as persistence_error:
                raise RuntimeError(
                    "Quality evaluation failed and the failed run could not be persisted."
                ) from persistence_error
            raise

        run_status = (
            "failed"
            if any(result.status == "failed" for result in results)
            else (
                "warning"
                if any(result.status == "warning" for result in results)
                else "passed"
            )
        )
        alert_severities = {
            value.strip().lower()
            for value in os.getenv("QUALITY_ALERT_SEVERITIES", "critical,high").split(
                ","
            )
            if value.strip()
        }
        alerts = [
            item
            for item in results
            if item.status in {"warning", "failed", "error"}
            and (
                item.severity in alert_severities
                or item.rule_type in {"freshness", "schema_change"}
            )
        ]
        if alerts:
            from data_quality.integrations.notifications import notify

            notify(
                {
                    "title": f"Data quality alert: {dataset}/{layer}",
                    "dataset": dataset,
                    "layer": layer,
                    "batch_id": str(batch_id) if batch_id else None,
                    "run_id": str(run_id),
                    "issues": [item.as_dict() for item in alerts],
                }
            )
        return {
            "run_id": str(run_id),
            "dataset": dataset,
            "layer": layer,
            "batch_id": str(batch_id) if batch_id else None,
            "status": run_status,
            "records_evaluated": max(
                (item.records_evaluated for item in results), default=0
            ),
            "records_failed": max((item.records_failed for item in results), default=0),
            "results": [item.as_dict() for item in results],
        }
