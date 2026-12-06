"""Read and safely trigger the existing Airflow DAGs."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, status

from backend.app.api.dependencies import require_admin
from backend.app.schemas.common import IngestionTrigger
from backend.app.services.airflow_service import (
    ALLOWED_DAGS,
    AirflowClient,
    IntegrationRequestError,
    IntegrationUnavailable,
)
from backend.app.services.query_service import redact_secrets

router = APIRouter()


def _call(operation):
    try:
        return redact_secrets(operation())
    except IntegrationUnavailable as exc:
        raise HTTPException(
            status_code=503,
            detail={"service": exc.service, "status": "unavailable"},
        ) from exc
    except IntegrationRequestError as exc:
        raise HTTPException(
            status_code=exc.status_code,
            detail="Airflow rejected the request.",
        ) from exc
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/dags")
def dags(
    limit: int = Query(100, ge=1, le=200), offset: int = Query(0, ge=0)
) -> dict[str, Any]:
    return _call(lambda: AirflowClient().list_dags(limit, offset))


@router.get("/dags/{dag_id}")
def dag(dag_id: str) -> dict[str, Any]:
    if dag_id not in ALLOWED_DAGS:
        raise HTTPException(status_code=404, detail="DAG is not in the API allowlist.")
    return _call(lambda: AirflowClient().dag(dag_id))


@router.get("/dags/{dag_id}/runs")
def dag_runs(
    dag_id: str,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    if dag_id not in ALLOWED_DAGS:
        raise HTTPException(status_code=404, detail="DAG is not in the API allowlist.")
    return _call(lambda: AirflowClient().dag_runs(dag_id, limit, offset))


@router.get("/dags/{dag_id}/runs/{run_id}/tasks")
def task_instances(dag_id: str, run_id: str) -> dict[str, Any]:
    if dag_id not in ALLOWED_DAGS:
        raise HTTPException(status_code=404, detail="DAG is not in the API allowlist.")
    return _call(lambda: AirflowClient().tasks(dag_id, run_id))


@router.post("/dags/{dag_id}/runs", status_code=status.HTTP_202_ACCEPTED)
def trigger_dag(
    dag_id: str,
    _admin: Annotated[dict[str, str], Depends(require_admin)],
    conf: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if dag_id not in ALLOWED_DAGS:
        raise HTTPException(status_code=404, detail="DAG is not in the API allowlist.")
    conf = conf or {}
    if dag_id == "source_ingestion":
        from ingestion.config.source_config import DATASETS

        try:
            ingestion = IngestionTrigger.model_validate(conf)
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail="Valid ingestion parameters are required."
            ) from exc
        if ingestion.dataset not in DATASETS:
            raise HTTPException(status_code=422, detail="Dataset is not configured.")
        conf = ingestion.model_dump()
    elif conf:
        raise HTTPException(
            status_code=422,
            detail="Configuration is not accepted for this DAG.",
        )
    return _call(lambda: AirflowClient().trigger(dag_id, conf))


@router.get("/health")
def airflow_health() -> dict[str, Any]:
    return _call(lambda: AirflowClient().service_health())
