"""FastAPI application entry point for DataOps AI."""

import logging
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException as StarletteHTTPException

from backend.app.api.v1.router import router as v1_router
from backend.app.config import get_settings
from backend.app.database import check_database_connection
from backend.app.middleware.request_context import RequestContextMiddleware

settings = get_settings()
logger = logging.getLogger("dataops.api")

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description="Intelligent Data Pipeline Monitoring & Data Quality Platform",
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(RequestContextMiddleware)
app.include_router(v1_router, prefix=settings.api_v1_prefix)


def _error(
    request: Request,
    code: str,
    message: str,
    status_code: int,
    details: Any = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        headers=headers,
        content={
            "error": {
                "code": code,
                "message": message,
                "request_id": getattr(request.state, "request_id", None),
                "details": details,
            }
        },
    )


@app.exception_handler(StarletteHTTPException)
async def http_error_handler(
    request: Request, exc: StarletteHTTPException
) -> JSONResponse:
    detail = exc.detail
    message = detail if isinstance(detail, str) else "Request could not be completed."
    return _error(
        request,
        "http_error",
        message,
        exc.status_code,
        detail if not isinstance(detail, str) else None,
        exc.headers,
    )


@app.exception_handler(RequestValidationError)
async def request_validation_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    return _error(
        request,
        "validation_error",
        "Request validation failed.",
        422,
        [
            {key: value for key, value in item.items() if key != "input"}
            for item in exc.errors()
        ],
    )


@app.exception_handler(SQLAlchemyError)
async def database_error_handler(
    request: Request, exc: SQLAlchemyError
) -> JSONResponse:
    logger.exception("database_request_failed", exc_info=exc)
    return _error(
        request,
        "database_unavailable",
        "The database request could not be completed.",
        503,
    )


@app.exception_handler(Exception)
async def unhandled_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception(
        "unhandled_api_request_error",
        exc_info=(type(exc), exc, exc.__traceback__),
    )
    return _error(
        request,
        "internal_error",
        "The request could not be completed.",
        500,
    )


@app.get("/", tags=["root"])
def read_root() -> dict[str, str]:
    """Return basic service metadata."""
    return {
        "service": settings.app_name,
        "version": settings.app_version,
        "docs": "/docs",
        "health": "/health",
    }


@app.get("/health", tags=["health"])
def health_check() -> dict[str, Any]:
    """Report application liveness and PostgreSQL database connectivity."""
    db_status = check_database_connection()
    overall_status = "healthy" if db_status["status"] == "connected" else "degraded"
    return {
        "status": overall_status,
        "service": settings.app_name,
        "version": settings.app_version,
        "environment": settings.environment,
        "timestamp": datetime.now(UTC).isoformat(),
        "database": db_status,
    }
