"""Configured sources, ingestion history, rejected records, and safe triggers."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import Connection

from backend.app.api.dependencies import require_admin
from backend.app.database import get_connection
from backend.app.schemas.common import IngestionTrigger, PageResponse
from backend.app.services.airflow_service import AirflowClient, IntegrationUnavailable
from backend.app.services.query_service import one, page, redact_secrets
from ingestion.config.source_config import DATASETS

router = APIRouter()


@router.get("/sources", response_model=PageResponse[dict[str, Any]])
def list_sources(
    connection: Annotated[Connection, Depends(get_connection)],
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    result = page(
        connection,
        "SELECT id, name, source_type, connection_config, is_active, created_at, updated_at "
        "FROM dataops.data_sources ORDER BY name LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.data_sources",
        limit=limit,
        offset=offset,
    )
    for item in result["items"]:
        item["connection_config"] = redact_secrets(item["connection_config"] or {})
    return result


@router.get("/sources/{source_id}")
def get_source(
    source_id: UUID, connection: Annotated[Connection, Depends(get_connection)]
) -> dict[str, Any]:
    result = one(
        connection,
        "SELECT id, name, source_type, connection_config, is_active, created_at, updated_at "
        "FROM dataops.data_sources WHERE id = :id",
        {"id": source_id},
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Data source not found.")
    result["connection_config"] = redact_secrets(result["connection_config"] or {})
    return result


@router.post("/runs", status_code=status.HTTP_202_ACCEPTED)
def trigger_ingestion(
    request: IngestionTrigger,
    _admin: Annotated[dict[str, str], Depends(require_admin)],
) -> dict[str, Any]:
    if request.dataset not in DATASETS:
        raise HTTPException(status_code=422, detail="Dataset is not configured.")
    try:
        response = AirflowClient().trigger(
            "source_ingestion",
            {
                "source": request.source,
                "dataset": request.dataset,
                "mode": request.mode,
                "lookback_seconds": request.lookback_seconds,
            },
        )
    except IntegrationUnavailable as exc:
        raise HTTPException(status_code=503, detail="Airflow is unavailable.") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"status": "triggered", "dag_id": "source_ingestion", "run": response}


@router.get("/batches", response_model=PageResponse[dict[str, Any]])
def ingestion_batches(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    batch_status: str | None = Query(
        None, alias="status", pattern="^(pending|running|succeeded|failed|partial)$"
    ),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    filters = ["1 = 1"]
    params: dict[str, Any] = {}
    if dataset:
        filters.append("d.name = :dataset")
        params["dataset"] = dataset
    if batch_status:
        filters.append("b.status = :batch_status")
        params["batch_status"] = batch_status
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT b.id, b.status, b.ingestion_mode, b.started_at, b.finished_at, "
        "b.records_received, b.records_loaded, b.records_updated, b.records_skipped, "
        "b.records_rejected, b.watermark_before, b.watermark_after, b.error_detail, "
        "d.name AS dataset_name, s.name AS source_name, b.pipeline_run_id "
        "FROM dataops.ingestion_batches b LEFT JOIN dataops.datasets d ON d.id = b.dataset_id "
        "LEFT JOIN dataops.data_sources s ON s.id = b.data_source_id "
        f"WHERE {where} ORDER BY b.created_at DESC LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.ingestion_batches b "
        "LEFT JOIN dataops.datasets d ON d.id = b.dataset_id "
        f"WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/batches/{batch_id}")
def get_batch(
    batch_id: UUID, connection: Annotated[Connection, Depends(get_connection)]
) -> dict[str, Any]:
    result = one(
        connection,
        "SELECT b.*, d.name AS dataset_name, s.name AS source_name "
        "FROM dataops.ingestion_batches b LEFT JOIN dataops.datasets d ON d.id = b.dataset_id "
        "LEFT JOIN dataops.data_sources s ON s.id = b.data_source_id WHERE b.id = :id",
        {"id": batch_id},
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Ingestion batch not found.")
    return result


@router.get("/rejected-records", response_model=PageResponse[dict[str, Any]])
def rejected_records(
    connection: Annotated[Connection, Depends(get_connection)],
    batch_id: UUID | None = None,
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    filters = ["1 = 1"]
    params: dict[str, Any] = {}
    if batch_id:
        filters.append("r.ingestion_batch_id = :batch_id")
        params["batch_id"] = batch_id
    if dataset:
        filters.append("d.name = :dataset")
        params["dataset"] = dataset
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT r.id, r.ingestion_batch_id, d.name AS dataset_name, r.record_key, "
        "r.payload, r.rejection_reason, r.source_locator, r.rejected_at "
        "FROM dataops.rejected_records r LEFT JOIN dataops.datasets d ON d.id = r.dataset_id "
        f"WHERE {where} ORDER BY r.rejected_at DESC LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.rejected_records r "
        "LEFT JOIN dataops.datasets d ON d.id = r.dataset_id "
        f"WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/watermarks", response_model=PageResponse[dict[str, Any]])
def watermarks(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    params: dict[str, Any] = {}
    where = ""
    if dataset:
        where = "WHERE d.name = :dataset"
        params["dataset"] = dataset
    return page(
        connection,
        "SELECT w.id, d.name AS dataset_name, w.watermark_key, w.watermark_value, "
        "w.updated_at FROM dataops.ingestion_watermarks w "
        "JOIN dataops.datasets d ON d.id = w.dataset_id "
        f"{where} ORDER BY d.name, w.watermark_key LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.ingestion_watermarks w "
        "JOIN dataops.datasets d ON d.id = w.dataset_id "
        f"{where}",
        params,
        limit=limit,
        offset=offset,
    )
