"""Airflow adapter for persisted quality checks and configurable quality gates."""

import logging
import os
from typing import Any
from uuid import UUID

from sqlalchemy import Engine

from data_quality.engine.quality_engine import QualityEngine
from data_quality.engine.repository import QualityRepository
from data_quality.engine.source_reader import load_related_records
from data_quality.integrations.spark_quality import rejection_result
from storage.object_store import ParquetObjectStore

logger = logging.getLogger(__name__)


def run_quality_check(
    engine: Engine,
    layer: str,
    dataset: str,
    batch_id: UUID | None = None,
    pipeline_run_id: UUID | None = None,
    pipeline_execution_ref: str | None = None,
) -> dict[str, Any]:
    if os.getenv("QUALITY_ENABLED", "true").lower() not in {"1", "true", "yes"}:
        return {"status": "disabled", "dataset": dataset, "layer": layer}
    store = ParquetObjectStore()
    records, related = load_related_records(dataset, layer, store, engine, batch_id)
    extra_results = []
    if layer == "silver":
        spark_result = rejection_result(engine, dataset, batch_id)
        if spark_result:
            extra_results.append(spark_result)
    result = QualityEngine(QualityRepository(engine)).run(
        dataset,
        layer,
        records,
        related,
        batch_id=batch_id,
        pipeline_run_id=pipeline_run_id,
        pipeline_execution_ref=pipeline_execution_ref,
        extra_results=extra_results,
    )
    blocking = {
        value.strip().lower()
        for value in os.getenv("QUALITY_BLOCKING_SEVERITIES", "critical").split(",")
        if value.strip()
    }
    blocking_failures = [
        item
        for item in result["results"]
        if item["status"] in {"failed", "error"} and item["severity"] in blocking
    ]
    logger.info(
        "Quality run %s completed for %s/%s status=%s rules=%d",
        result["run_id"],
        dataset,
        layer,
        result["status"],
        len(result["results"]),
    )
    if blocking_failures:
        failed_keys = ", ".join(item["rule_key"] for item in blocking_failures)
        raise RuntimeError(
            f"Quality gate blocked {dataset}/{layer}; failed blocking rules: {failed_keys}"
        )
    return {key: value for key, value in result.items() if key != "results"} | {
        "failed_rules": [
            item["rule_key"]
            for item in result["results"]
            if item["status"] in {"failed", "error"}
        ],
        "warning_rules": [
            item["rule_key"]
            for item in result["results"]
            if item["status"] == "warning"
        ],
    }
