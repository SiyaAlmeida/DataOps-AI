"""Pipeline definitions, application runs, task history, and safe triggers."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import Connection

from backend.app.api.dependencies import require_admin
from backend.app.database import get_connection
from backend.app.schemas.common import PageResponse
from backend.app.services.airflow_service import (
    AirflowClient,
    IntegrationRequestError,
    IntegrationUnavailable,
)
from backend.app.services.query_service import one, page, redact_secrets
from ingestion.config.source_config import DATASETS

router = APIRouter()


@router.get("", response_model=PageResponse[dict[str, Any]])
def list_pipelines(
    connection: Annotated[Connection, Depends(get_connection)],
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    result = page(
        connection,
        "SELECT id, name, description, configuration, is_active, created_at, updated_at "
        "FROM dataops.pipelines ORDER BY name LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.pipelines",
        limit=limit,
        offset=offset,
    )
    for pipeline in result["items"]:
        pipeline["configuration"] = redact_secrets(pipeline.get("configuration") or {})
    return result


@router.get("/errors", response_model=PageResponse[dict[str, Any]])
def recent_pipeline_errors(
    connection: Annotated[Connection, Depends(get_connection)],
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    return page(
        connection,
        "SELECT r.id, p.name AS pipeline_name, r.status, r.started_at, r.finished_at, "
        "r.error_message FROM dataops.pipeline_runs r JOIN dataops.pipelines p ON p.id = r.pipeline_id "
        "WHERE r.status = 'failed' ORDER BY coalesce(r.finished_at, r.started_at) DESC "
        "LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.pipeline_runs WHERE status = 'failed'",
        limit=limit,
        offset=offset,
    )


@router.get("/{pipeline_id}")
def get_pipeline(
    pipeline_id: UUID, connection: Annotated[Connection, Depends(get_connection)]
) -> dict[str, Any]:
    result = one(
        connection,
        "SELECT id, name, description, configuration, is_active, created_at, updated_at "
        "FROM dataops.pipelines WHERE id = :id",
        {"id": pipeline_id},
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Pipeline not found.")
    result["configuration"] = redact_secrets(result.get("configuration") or {})
    return result


@router.get("/{pipeline_id}/runs", response_model=PageResponse[dict[str, Any]])
def pipeline_runs(
    pipeline_id: UUID,
    connection: Annotated[Connection, Depends(get_connection)],
    run_status: str | None = Query(
        None,
        alias="status",
        pattern="^(queued|running|succeeded|partial|failed|cancelled)$",
    ),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    if (
        one(
            connection,
            "SELECT id FROM dataops.pipelines WHERE id = :id",
            {"id": pipeline_id},
        )
        is None
    ):
        raise HTTPException(status_code=404, detail="Pipeline not found.")
    filters = ["pipeline_id = :pipeline_id"]
    params: dict[str, Any] = {"pipeline_id": pipeline_id}
    if run_status:
        filters.append("status = :run_status")
        params["run_status"] = run_status
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT id, pipeline_id, status, started_at, finished_at, rows_read, rows_written, "
        "records_rejected, records_skipped, error_message, run_context, created_at "
        f"FROM dataops.pipeline_runs WHERE {where} ORDER BY created_at DESC LIMIT :limit OFFSET :offset",
        f"SELECT count(*) FROM dataops.pipeline_runs WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/runs/{run_id}")
def get_pipeline_run(
    run_id: UUID, connection: Annotated[Connection, Depends(get_connection)]
) -> dict[str, Any]:
    result = one(
        connection,
        "SELECT r.*, p.name AS pipeline_name FROM dataops.pipeline_runs r "
        "JOIN dataops.pipelines p ON p.id = r.pipeline_id WHERE r.id = :id",
        {"id": run_id},
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Pipeline run not found.")
    return result


@router.get("/runs/{run_id}/tasks", response_model=PageResponse[dict[str, Any]])
def run_tasks(
    run_id: UUID,
    connection: Annotated[Connection, Depends(get_connection)],
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    run = one(
        connection,
        "SELECT run_context FROM dataops.pipeline_runs WHERE id = :id",
        {"id": run_id},
    )
    if run is None:
        raise HTTPException(status_code=404, detail="Pipeline run not found.")
    airflow_run_id = (run.get("run_context") or {}).get("airflow_run_id")
    if not airflow_run_id:
        return {"items": [], "total": 0, "limit": limit, "offset": offset}
    params = {"run_id": airflow_run_id}
    return page(
        connection,
        "SELECT id, dag_id, dag_run_id, task_id, try_number, status, retry_count, "
        "started_at, finished_at, duration_seconds, records_processed, error_detail "
        "FROM dataops.airflow_task_executions WHERE dag_run_id = :run_id "
        "ORDER BY started_at LIMIT :limit OFFSET :offset",
        "SELECT count(*) FROM dataops.airflow_task_executions WHERE dag_run_id = :run_id",
        params,
        limit=limit,
        offset=offset,
    )


@router.post("/{pipeline_id}/trigger", status_code=status.HTTP_202_ACCEPTED)
def trigger_pipeline(
    pipeline_id: UUID,
    connection: Annotated[Connection, Depends(get_connection)],
    _admin: Annotated[dict[str, str], Depends(require_admin)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
) -> dict[str, Any]:
    pipeline = one(
        connection,
        "SELECT name, configuration FROM dataops.pipelines WHERE id = :id AND is_active",
        {"id": pipeline_id},
    )
    if pipeline is None:
        raise HTTPException(status_code=404, detail="Active pipeline not found.")
    if dataset and dataset not in DATASETS:
        raise HTTPException(status_code=422, detail="Dataset is not configured.")
    config = pipeline.get("configuration") or {}
    dag_id = config.get("airflow_dag_id")
    if not dag_id:
        raise HTTPException(
            status_code=409,
            detail="Pipeline has no configured Airflow DAG mapping.",
        )
    conf = {"dataset": dataset} if dataset else {}
    try:
        return AirflowClient().trigger(str(dag_id), conf)
    except IntegrationUnavailable as exc:
        raise HTTPException(status_code=503, detail="Airflow is unavailable.") from exc
    except IntegrationRequestError as exc:
        raise HTTPException(
            status_code=exc.status_code, detail="Airflow rejected the request."
        ) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
