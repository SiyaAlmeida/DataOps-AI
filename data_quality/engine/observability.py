"""Transparent freshness, volume, and schema-change monitoring."""

import os
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from data_quality.engine.models import QualityResult
from data_quality.utils.quality_helpers import parse_timestamp, unwrap_record


def observe(
    dataset: str,
    layer: str,
    records: Sequence[Mapping[str, Any]],
    previous_schema: dict[str, Any] | None,
    previous_volume: float | None,
) -> tuple[list[QualityResult], list[dict[str, Any]], dict[str, str]]:
    schema = infer_schema(records)
    schema_result, schema_changes = _schema_result(dataset, schema, previous_schema)
    freshness_result, freshness_observation = _freshness_result(dataset, records)
    volume_result, volume_observation = _volume_result(
        dataset, len(records), previous_volume
    )
    results = [freshness_result, volume_result, schema_result]
    observations = [
        freshness_observation,
        volume_observation,
        {
            "metric_name": "schema.change",
            "metric_value": float(bool(schema_changes)),
            "status": "changed" if schema_changes else "ok",
            "details": schema_changes,
        },
        {
            "metric_name": "volume.records",
            "metric_value": float(len(records)),
            "status": "ok",
            "details": {"records": len(records)},
        },
    ]
    return results, observations, schema


def infer_schema(records: Sequence[Mapping[str, Any]]) -> dict[str, str]:
    values_by_column: dict[str, set[str]] = defaultdict(set)
    for envelope in records:
        row = unwrap_record(envelope)
        for column, value in row.items():
            values_by_column[str(column)]
            if value is not None:
                values_by_column[str(column)].add(_type_name(value))
    return {
        column: "|".join(sorted(type_names)) if type_names else "null"
        for column, type_names in sorted(values_by_column.items())
    }


def _type_name(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if hasattr(value, "as_tuple"):
        return "decimal"
    if isinstance(value, datetime):
        return "timestamp"
    return "string"


def _schema_result(
    dataset: str,
    schema: dict[str, str],
    previous: dict[str, Any] | None,
) -> tuple[QualityResult, dict[str, Any]]:
    changes: dict[str, Any] = {"added": [], "removed": [], "type_changed": {}}
    if previous is not None:
        changes["added"] = sorted(set(schema).difference(previous))
        changes["removed"] = sorted(set(previous).difference(schema))
        changes["type_changed"] = {
            column: {"previous": previous[column], "current": schema[column]}
            for column in sorted(set(previous).intersection(schema))
            if previous[column] != schema[column]
            and "null" not in {previous[column], schema[column]}
        }
    changed = bool(changes["added"] or changes["removed"] or changes["type_changed"])
    blocking = os.getenv("QUALITY_SCHEMA_CHANGE_BLOCKING", "false").lower() in {
        "1",
        "true",
        "yes",
    }
    status = "failed" if changed and blocking else "warning" if changed else "passed"
    return (
        QualityResult(
            rule_key=f"{dataset}.observability.schema_change",
            rule_name="Dataset schema has no unexpected changes",
            rule_type="schema_change",
            severity="high" if blocking else "medium",
            status=status,
            records_evaluated=1,
            records_passed=0 if changed else 1,
            records_failed=1 if changed else 0,
            failure_percentage=100.0 if changed else 0.0,
            metrics={"changes": changes, "has_previous_snapshot": previous is not None},
            sample_failures=[changes] if changed else [],
        ),
        changes,
    )


def _freshness_result(
    dataset: str,
    records: Sequence[Mapping[str, Any]],
) -> tuple[QualityResult, dict[str, Any]]:
    now = datetime.now(UTC)
    timestamps = []
    for envelope in records:
        row = unwrap_record(envelope)
        metadata = (
            envelope.get("_metadata", {}) if isinstance(envelope, Mapping) else {}
        )
        candidates = [
            metadata.get("silver_transformed_at"),
            metadata.get("ingested_at"),
            row.get("updated_at"),
            row.get("created_at"),
            row.get("ordered_at"),
        ]
        parsed = next(
            (parse_timestamp(value) for value in candidates if parse_timestamp(value)),
            None,
        )
        if parsed:
            timestamps.append(
                parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed
            )
    latest = max(timestamps) if timestamps else None
    max_age = int(os.getenv("QUALITY_FRESHNESS_MAX_AGE_SECONDS", str(7 * 24 * 60 * 60)))
    age = (now - latest).total_seconds() if latest else None
    stale = bool(records) and (age is None or age > max_age)
    result = QualityResult(
        rule_key=f"{dataset}.observability.freshness",
        rule_name="Dataset update is within the freshness objective",
        rule_type="freshness",
        severity="high",
        status="failed" if stale else "passed",
        records_evaluated=1 if records else 0,
        records_passed=0 if stale else (1 if records else 0),
        records_failed=1 if stale else 0,
        failure_percentage=100.0 if stale else 0.0,
        failure_threshold=float(max_age),
        metrics={
            "latest_timestamp": latest.isoformat() if latest else None,
            "age_seconds": age,
            "expected_max_age_seconds": max_age,
            "max_age_seconds": max_age,
        },
        sample_failures=[{"reason": "no parseable data timestamp"}]
        if records and latest is None
        else [],
    )
    return result, {
        "metric_name": "freshness.age_seconds",
        "metric_value": age,
        "status": "critical" if stale else "ok",
        "details": {
            "max_age_seconds": max_age,
            "latest_timestamp": latest.isoformat() if latest else None,
        },
    }


def _volume_result(
    dataset: str, current: int, previous: float | None
) -> tuple[QualityResult, dict[str, Any]]:
    warning_pct = float(os.getenv("QUALITY_VOLUME_WARNING_PCT", "50"))
    failure_pct = float(os.getenv("QUALITY_VOLUME_FAILURE_PCT", "80"))
    change_pct = None
    if previous is not None:
        if previous == 0:
            change_pct = 0.0 if current == 0 else 100.0
        else:
            change_pct = abs(current - previous) / previous * 100
    status = "passed"
    failed = 0
    if change_pct is not None and change_pct > failure_pct:
        status, failed = "failed", 1
    elif change_pct is not None and change_pct > warning_pct:
        status, failed = "warning", 1
    result = QualityResult(
        rule_key=f"{dataset}.observability.volume_change",
        rule_name="Dataset volume change is within configured thresholds",
        rule_type="volume_change",
        severity="medium",
        status=status,
        records_evaluated=1 if previous is not None else 0,
        records_passed=0 if failed else (1 if previous is not None else 0),
        records_failed=failed,
        failure_percentage=100.0 if failed else 0.0,
        warning_threshold=warning_pct,
        failure_threshold=failure_pct,
        metrics={
            "current_records": current,
            "previous_records": previous,
            "change_percentage": change_pct,
        },
        sample_failures=(
            [
                {
                    "current_records": current,
                    "previous_records": previous,
                    "change_percentage": change_pct,
                }
            ]
            if failed
            else []
        ),
    )
    return result, {
        "metric_name": "volume.change_percentage",
        "metric_value": change_pct,
        "status": "critical"
        if status == "failed"
        else "warning"
        if status == "warning"
        else "ok",
        "details": {"current_records": current, "previous_records": previous},
    }
