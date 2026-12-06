"""Freshness, volume, schema, and pipeline execution observations."""

from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy import Connection, text

from backend.app.database import get_connection
from backend.app.schemas.common import PageResponse
from backend.app.services.query_service import page

router = APIRouter()


@router.get("/observations", response_model=PageResponse[dict[str, Any]])
def observations(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    layer: str | None = Query(None, pattern="^(source|bronze|silver|gold|pipeline)$"),
    metric_name: str | None = Query(None, max_length=160),
    since: datetime | None = None,
    until: datetime | None = None,
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    filters = ["1 = 1"]
    params: dict[str, Any] = {}
    for column, value, key in (
        ("dataset_name", dataset, "dataset"),
        ("layer", layer, "layer"),
        ("metric_name", metric_name, "metric_name"),
    ):
        if value is not None:
            filters.append(f"{column} = :{key}")
            params[key] = value
    if since:
        filters.append("observed_at >= :since")
        params["since"] = since
    if until:
        filters.append("observed_at <= :until")
        params["until"] = until
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT id, dataset_name, layer, batch_id, pipeline_run_id, metric_name, "
        "metric_value, status, details, observed_at FROM dataops.dataset_observations "
        f"WHERE {where} ORDER BY observed_at DESC LIMIT :limit OFFSET :offset",
        f"SELECT count(*) FROM dataops.dataset_observations WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/freshness")
def freshness(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
) -> list[dict[str, Any]]:
    params: dict[str, Any] = {}
    where = ""
    if dataset:
        where = "AND dataset_name = :dataset"
        params["dataset"] = dataset
    result = (
        connection.execute(
            text(
                "SELECT DISTINCT ON (dataset_name, layer) dataset_name, layer, metric_value "
                "AS age_seconds, status, details, observed_at "
                "FROM dataops.dataset_observations WHERE metric_name = 'freshness.age_seconds' "
                f"{where} ORDER BY dataset_name, layer, observed_at DESC"
            ),
            params,
        )
        .mappings()
        .all()
    )
    return [dict(row) for row in result]


@router.get("/volumes", response_model=PageResponse[dict[str, Any]])
def volumes(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    where = "WHERE metric_name IN ('volume.records', 'volume.change_percentage')"
    params: dict[str, Any] = {}
    if dataset:
        where += " AND dataset_name = :dataset"
        params["dataset"] = dataset
    return page(
        connection,
        "SELECT id, dataset_name, layer, batch_id, metric_name, metric_value, status, "
        "details, observed_at FROM dataops.dataset_observations "
        f"{where} ORDER BY observed_at DESC LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.dataset_observations " + where,
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/schemas/{dataset}")
def schema_history(
    dataset: str,
    connection: Annotated[Connection, Depends(get_connection)],
    layer: str | None = Query(None, pattern="^(source|bronze|silver|gold)$"),
    limit: int = Query(20, ge=1, le=200),
) -> dict[str, Any]:
    params: dict[str, Any] = {"dataset": dataset, "limit": limit}
    layer_filter = ""
    if layer:
        layer_filter = "AND layer = :layer"
        params["layer"] = layer
    rows = (
        connection.execute(
            text(
                "SELECT id, dataset_name, layer, batch_id, schema_fingerprint, "
                "schema_definition, captured_at FROM dataops.dataset_schema_snapshots "
                f"WHERE dataset_name = :dataset {layer_filter} "
                "ORDER BY captured_at DESC LIMIT :limit"
            ),
            params,
        )
        .mappings()
        .all()
    )
    return {"dataset": dataset, "items": [dict(row) for row in rows]}


@router.get("/pipeline-trends")
def pipeline_trends(
    connection: Annotated[Connection, Depends(get_connection)],
    limit: int = Query(100, ge=1, le=500),
) -> list[dict[str, Any]]:
    rows = (
        connection.execute(
            text(
                "SELECT dag_id, status, started_at, finished_at, duration_seconds, "
                "retry_count, records_processed, error_detail FROM dataops.airflow_task_executions "
                "ORDER BY started_at DESC LIMIT :limit"
            ),
            {"limit": limit},
        )
        .mappings()
        .all()
    )
    return [dict(row) for row in rows]
