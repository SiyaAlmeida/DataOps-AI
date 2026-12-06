"""Quality rule catalogue, persisted checks, and on-demand engine execution."""

from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import Connection, text

from backend.app.api.dependencies import require_admin
from backend.app.database import engine, get_connection
from backend.app.schemas.common import PageResponse
from backend.app.services.query_service import one, page
from data_quality.engine.quality_engine import QualityEngine, load_rule_config
from data_quality.engine.repository import QualityRepository
from data_quality.engine.source_reader import load_related_records
from ingestion.config.source_config import DATASETS

router = APIRouter()


@router.get("/rules", response_model=PageResponse[dict[str, Any]])
def list_rules(
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    try:
        configured = load_rule_config().get("datasets", {})
    except (OSError, ValueError) as exc:
        raise HTTPException(
            status_code=503, detail="Quality rule configuration is unavailable."
        ) from exc
    items = []
    for name, dataset_rules in configured.items():
        if dataset and dataset != name:
            continue
        for rule in dataset_rules.get("rules", []):
            items.append({"dataset": name, **rule})
    selected = items[offset : offset + limit]
    return {"items": selected, "total": len(items), "limit": limit, "offset": offset}


@router.get("/rules/{rule_key}")
def get_rule(rule_key: str) -> dict[str, Any]:
    for dataset, config in load_rule_config().get("datasets", {}).items():
        for rule in config.get("rules", []):
            if rule.get("id") == rule_key:
                return {"dataset": dataset, **rule}
    raise HTTPException(status_code=404, detail="Quality rule not found.")


@router.post("/checks", status_code=status.HTTP_201_CREATED)
def run_quality_check(
    _admin: Annotated[dict[str, str], Depends(require_admin)],
    dataset: str = Query(..., pattern="^[a-z_]{1,64}$"),
    layer: str = Query(..., pattern="^(source|bronze|silver|gold)$"),
    batch_id: UUID | None = None,
) -> dict[str, Any]:
    if dataset not in DATASETS:
        raise HTTPException(status_code=422, detail="Dataset is not configured.")
    if layer in {"bronze", "silver"} and batch_id is None:
        raise HTTPException(
            status_code=422, detail="batch_id is required for Bronze and Silver checks."
        )
    try:
        from storage.object_store import ParquetObjectStore

        records, related = load_related_records(
            dataset, layer, ParquetObjectStore(), engine, batch_id
        )
        return QualityEngine(QualityRepository(engine)).run(
            dataset, layer, records, related, batch_id=batch_id
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/checks", response_model=PageResponse[dict[str, Any]])
def quality_history(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    layer: str | None = Query(None, pattern="^(source|bronze|silver|gold|pipeline)$"),
    run_status: str | None = Query(
        None, alias="status", pattern="^(running|passed|warning|failed|error)$"
    ),
    severity: str | None = Query(None, pattern="^(critical|high|medium|low)$"),
    since: datetime | None = None,
    until: datetime | None = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    filters = ["1 = 1"]
    params: dict[str, Any] = {}
    for column, value, key in (
        ("dataset_name", dataset, "dataset"),
        ("layer", layer, "layer"),
        ("status", run_status, "run_status"),
    ):
        if value is not None:
            filters.append(f"r.{column} = :{key}")
            params[key] = value
    if since:
        filters.append("r.started_at >= :since")
        params["since"] = since
    if until:
        filters.append("r.started_at <= :until")
        params["until"] = until
    if severity:
        filters.append(
            "EXISTS (SELECT 1 FROM dataops.quality_check_results qr "
            "WHERE qr.check_run_id = r.id AND qr.severity = :severity)"
        )
        params["severity"] = severity
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT r.id, r.dataset_name, r.layer, r.batch_id, r.pipeline_run_id, "
        "r.pipeline_execution_ref, r.status, r.records_evaluated, r.records_passed, "
        "r.records_failed, r.started_at, r.finished_at, r.duration_seconds, r.error_detail "
        f"FROM dataops.quality_check_runs r WHERE {where} "
        "ORDER BY r.started_at DESC LIMIT :limit OFFSET :offset",
        f"SELECT count(*) FROM dataops.quality_check_runs r WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/checks/{run_id}")
def get_quality_check(
    run_id: UUID, connection: Annotated[Connection, Depends(get_connection)]
) -> dict[str, Any]:
    run = one(
        connection,
        "SELECT * FROM dataops.quality_check_runs WHERE id = :id",
        {"id": run_id},
    )
    if run is None:
        raise HTTPException(status_code=404, detail="Quality check run not found.")
    results = (
        connection.execute(
            text(
                "SELECT id, rule_key, severity, status, records_evaluated, records_passed, "
                "records_failed, failure_percentage, warning_threshold, failure_threshold, "
                "metrics, sample_failures, error_detail, executed_at "
                "FROM dataops.quality_check_results WHERE check_run_id = :id ORDER BY rule_key"
            ),
            {"id": run_id},
        )
        .mappings()
        .all()
    )
    run["results"] = [dict(row) for row in results]
    return run


@router.get("/statistics")
def quality_statistics(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
) -> dict[str, Any]:
    where = "WHERE dataset_name = :dataset" if dataset else ""
    params = {"dataset": dataset} if dataset else {}
    return (
        one(
            connection,
            "SELECT count(*) AS total_checks, "
            "count(*) FILTER (WHERE status IN ('failed', 'error')) AS failed_checks, "
            "count(*) FILTER (WHERE status = 'warning') AS warning_checks, "
            "count(*) FILTER (WHERE status = 'passed') AS passed_checks "
            f"FROM dataops.quality_check_runs {where}",
            params,
        )
        or {}
    )
