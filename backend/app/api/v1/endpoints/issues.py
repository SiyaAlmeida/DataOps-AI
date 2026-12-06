"""Quality issue listing and lifecycle management."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import Connection

from backend.app.api.dependencies import require_admin
from backend.app.database import engine, get_connection
from backend.app.schemas.common import IssueUpdate, PageResponse
from backend.app.services.query_service import one, page
from data_quality.engine.repository import QualityRepository

router = APIRouter()


@router.get("", response_model=PageResponse[dict[str, Any]])
def list_issues(
    connection: Annotated[Connection, Depends(get_connection)],
    issue_status: str | None = Query(
        None, alias="status", pattern="^(open|acknowledged|resolved|ignored)$"
    ),
    severity: str | None = Query(None, pattern="^(critical|high|medium|low)$"),
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    filters = ["1 = 1"]
    params: dict[str, Any] = {}
    for column, value, key in (
        ("status", issue_status, "status"),
        ("severity", severity, "severity"),
        ("dataset_name", dataset, "dataset"),
    ):
        if value is not None:
            filters.append(f"{column} = :{key}")
            params[key] = value
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT id, fingerprint, dataset_name, layer, batch_id, pipeline_run_id, "
        "pipeline_execution_ref, rule_key, severity, status, issue_detail, first_seen_at, "
        "last_seen_at, occurrence_count, acknowledged_at, resolved_at, resolution_notes "
        f"FROM dataops.quality_issues WHERE {where} "
        "ORDER BY last_seen_at DESC LIMIT :limit OFFSET :offset",
        f"SELECT count(*) FROM dataops.quality_issues WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/{issue_id}")
def get_issue(
    issue_id: UUID, connection: Annotated[Connection, Depends(get_connection)]
) -> dict[str, Any]:
    result = one(
        connection,
        "SELECT * FROM dataops.quality_issues WHERE id = :id",
        {"id": issue_id},
    )
    if result is None:
        raise HTTPException(status_code=404, detail="Issue not found.")
    return result


@router.patch("/{issue_id}")
def update_issue(
    issue_id: UUID,
    request: IssueUpdate,
    _admin: Annotated[dict[str, str], Depends(require_admin)],
) -> dict[str, Any]:
    try:
        QualityRepository(engine).update_issue(issue_id, request.status, request.notes)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail="Issue not found.") from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"id": issue_id, "status": request.status, "resolution_notes": request.notes}
