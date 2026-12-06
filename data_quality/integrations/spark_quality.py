"""Publish existing Spark/Python Silver rejection counts without rerunning rules."""

from uuid import UUID

from sqlalchemy import Engine, text

from data_quality.engine.models import QualityResult


def rejection_result(
    engine: Engine,
    dataset: str,
    batch_id: UUID | None,
) -> QualityResult | None:
    if batch_id is None:
        return None
    with engine.connect() as connection:
        row = (
            connection.execute(
                text(
                    "SELECT records_read, records_rejected, transformation_name "
                    "FROM dataops.transformation_runs "
                    "WHERE source_batch_id = :batch AND dataset_name = :dataset "
                    "AND target_layer = 'silver' AND status IN ('succeeded', 'partial') "
                    "ORDER BY started_at DESC LIMIT 1"
                ),
                {"batch": batch_id, "dataset": dataset},
            )
            .mappings()
            .one_or_none()
        )
    if row is None:
        return None
    evaluated = int(row["records_read"])
    failed = int(row["records_rejected"])
    return QualityResult(
        rule_key=f"{dataset}.spark.silver_rejected_records",
        rule_name="Silver transformation rejected-record count",
        rule_type="transformation_rejections",
        severity="high",
        status="failed" if failed else "passed",
        records_evaluated=evaluated,
        records_passed=max(0, evaluated - failed),
        records_failed=failed,
        failure_percentage=(failed / evaluated * 100) if evaluated else 0.0,
        warning_threshold=0,
        failure_threshold=0,
        metrics={
            "transformation": row["transformation_name"],
            "rejected_records": failed,
        },
        sample_failures=[],
    )
