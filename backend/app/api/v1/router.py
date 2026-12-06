"""Aggregate versioned API endpoints."""

from fastapi import APIRouter, Depends

from backend.app.api.dependencies import current_user
from backend.app.api.v1.endpoints import (
    airflow,
    auth,
    cdc,
    datasets,
    health,
    ingestion,
    issues,
    lineage,
    observability,
    overview,
    pipelines,
    quality,
)

router = APIRouter()
router.include_router(health.router, prefix="/health", tags=["health"])
router.include_router(auth.router, prefix="/auth", tags=["authentication"])
protected = APIRouter(dependencies=[Depends(current_user)])
protected.include_router(overview.router, prefix="/overview", tags=["overview"])
protected.include_router(pipelines.router, prefix="/pipelines", tags=["pipelines"])
protected.include_router(ingestion.router, prefix="/ingestion", tags=["ingestion"])
protected.include_router(datasets.router, prefix="/datasets", tags=["datasets"])
protected.include_router(quality.router, prefix="/quality", tags=["data quality"])
protected.include_router(
    observability.router, prefix="/observability", tags=["observability"]
)
protected.include_router(issues.router, prefix="/issues", tags=["issues"])
protected.include_router(airflow.router, prefix="/airflow", tags=["airflow"])
protected.include_router(cdc.router, prefix="/cdc", tags=["cdc"])
protected.include_router(lineage.router, prefix="/lineage", tags=["lineage"])
router.include_router(protected)
