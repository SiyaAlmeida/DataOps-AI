"""Versioned service health endpoint."""

from typing import Any

from fastapi import APIRouter

from backend.app.config import get_settings
from backend.app.database import check_database_connection

router = APIRouter()


@router.get("", summary="Check API and database connectivity")
def versioned_health() -> dict[str, Any]:
    settings = get_settings()
    database = check_database_connection()
    return {
        "status": "healthy" if database["status"] == "connected" else "degraded",
        "service": settings.app_name,
        "version": settings.app_version,
        "environment": settings.environment,
        "database": database,
    }
