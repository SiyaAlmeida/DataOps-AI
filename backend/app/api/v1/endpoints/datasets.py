"""Dataset catalogue and observed storage statistics."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import Connection

from backend.app.database import get_connection
from backend.app.schemas.common import PageResponse
from backend.app.services.query_service import one, page
from ingestion.config.source_config import DATASETS

router = APIRouter()


@router.get("", response_model=PageResponse[dict[str, Any]])
def list_datasets(
    connection: Annotated[Connection, Depends(get_connection)],
    source_id: UUID | None = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    where = "WHERE data_source_id = :source_id" if source_id else ""
    params = {"source_id": source_id} if source_id else {}
    return page(
        connection,
        "SELECT id, data_source_id, name, schema_name, table_name, description, "
        "expected_schema, created_at, updated_at FROM dataops.datasets "
        f"{where} ORDER BY name LIMIT :limit OFFSET :offset",
        f"SELECT count(*) FROM dataops.datasets {where}",
        params,
        limit=limit,
        offset=offset,
    )


@router.get("/{dataset_name}")
def get_dataset(
    dataset_name: str,
    connection: Annotated[Connection, Depends(get_connection)],
) -> dict[str, Any]:
    try:
        spec = DATASETS[dataset_name]
    except KeyError as exc:
        raise HTTPException(
            status_code=404, detail="Dataset is not configured."
        ) from exc
    metadata = one(
        connection,
        "SELECT id, data_source_id, name, schema_name, table_name, description, "
        "expected_schema, created_at, updated_at FROM dataops.datasets "
        "WHERE name = :name OR (schema_name = :schema AND table_name = :table) "
        "ORDER BY (name = :name) DESC LIMIT 1",
        {"name": dataset_name, "schema": spec.schema, "table": spec.table},
    )
    row_count = int(
        connection.exec_driver_sql(
            f'SELECT count(*) FROM "{spec.schema}"."{spec.table}"'
        ).scalar_one()
    )
    return {
        "name": dataset_name,
        "schema_name": spec.schema,
        "table_name": spec.table,
        "primary_key": list(spec.primary_key),
        "fields": sorted(spec.fields),
        "watermark_column": spec.watermark_column,
        "record_count": row_count,
        "metadata": metadata,
    }


@router.get("/{dataset_name}/statistics")
def dataset_statistics(
    dataset_name: str,
    connection: Annotated[Connection, Depends(get_connection)],
) -> dict[str, Any]:
    try:
        spec = DATASETS[dataset_name]
    except KeyError as exc:
        raise HTTPException(
            status_code=404, detail="Dataset is not configured."
        ) from exc
    row = (
        connection.exec_driver_sql(
            f"SELECT count(*) AS record_count, max(updated_at) AS last_updated "
            f'FROM "{spec.schema}"."{spec.table}"'
        )
        .mappings()
        .one()
    )
    return {"dataset": dataset_name, **dict(row)}
