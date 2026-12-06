"""Typed result models shared by quality checks and observability rules."""

from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any


@dataclass(frozen=True)
class QualityResult:
    rule_key: str
    rule_name: str
    rule_type: str
    severity: str
    status: str
    records_evaluated: int
    records_passed: int
    records_failed: int
    failure_percentage: float
    warning_threshold: float | None = None
    failure_threshold: float | None = None
    metrics: dict[str, Any] = field(default_factory=dict)
    configuration: dict[str, Any] = field(default_factory=dict)
    sample_failures: list[dict[str, Any]] = field(default_factory=list)
    error_detail: str | None = None
    executed_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_result(
    rule: dict[str, Any],
    checked: int,
    failures: list[dict[str, Any]],
    metrics: dict[str, Any] | None = None,
) -> QualityResult:
    failed = min(int((metrics or {}).get("failed_records", len(failures))), checked)
    failure_percentage = (failed / checked * 100) if checked else 0.0
    warning = float(rule.get("warning_threshold_pct", 0))
    failure = float(rule.get("failure_threshold_pct", 0))
    if failed == 0:
        status = "passed"
    elif failure_percentage > failure:
        status = "failed"
    elif failure_percentage > warning:
        status = "warning"
    else:
        status = "passed"
    return QualityResult(
        rule_key=rule["id"],
        rule_name=rule["name"],
        rule_type=rule["type"],
        severity=rule["severity"],
        status=status,
        records_evaluated=checked,
        records_passed=max(0, checked - failed),
        records_failed=failed,
        failure_percentage=failure_percentage,
        warning_threshold=warning,
        failure_threshold=failure,
        metrics=metrics or {},
        configuration={
            key: value for key, value in rule.items() if key not in {"id", "name"}
        },
        sample_failures=failures[:10],
    )
