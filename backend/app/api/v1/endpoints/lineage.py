"""Dataset lineage graph assembled from persisted ingestion and transformation records."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import Connection, text

from backend.app.database import get_connection
from backend.app.services.query_service import page
from ingestion.config.source_config import DATASETS

router = APIRouter()


@router.get("", response_model=dict[str, Any])
def lineage_graph(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str = Query(..., pattern="^[a-z_]{1,64}$"),
    limit: int = Query(100, ge=1, le=500),
) -> dict[str, Any]:
    if dataset not in DATASETS:
        raise HTTPException(status_code=404, detail="Dataset is not configured.")
    batches = (
        connection.execute(
            text(
                "SELECT b.id, b.status, b.started_at, b.finished_at, b.records_received, "
                "b.records_loaded, b.records_rejected, b.pipeline_run_id "
                "FROM dataops.ingestion_batches b JOIN dataops.datasets d ON d.id = b.dataset_id "
                "WHERE d.name = :dataset ORDER BY b.created_at DESC LIMIT :limit"
            ),
            {"dataset": dataset, "limit": limit},
        )
        .mappings()
        .all()
    )
    transformations = (
        connection.execute(
            text(
                "SELECT tr.id, tr.source_batch_id, tr.source_layer, tr.target_layer, "
                "tr.transformation_name, tr.status, tr.records_read, tr.records_written, "
                "tr.records_rejected, tr.started_at, tr.finished_at, "
                "tb.output_path FROM dataops.transformation_runs tr "
                "LEFT JOIN dataops.transformation_batch_lineage tb "
                "ON tb.transformation_run_id = tr.id AND tb.dataset_name = tr.dataset_name "
                "WHERE tr.dataset_name = :dataset ORDER BY tr.started_at DESC LIMIT :limit"
            ),
            {"dataset": dataset, "limit": limit},
        )
        .mappings()
        .all()
    )
    nodes: dict[str, dict[str, Any]] = {}
    edges = []
    for batch in batches:
        source_id = f"source:{dataset}"
        bronze_id = f"bronze:{dataset}"
        nodes[source_id] = {"id": source_id, "type": "source", "dataset": dataset}
        nodes[bronze_id] = {
            "id": bronze_id,
            "type": "layer",
            "layer": "bronze",
            "dataset": dataset,
        }
        edges.append(
            {
                "from": source_id,
                "to": bronze_id,
                "type": "ingestion",
                "batch_id": batch["id"],
            }
        )
    for transformation in transformations:
        source_id = f"{transformation['source_layer']}:{dataset}"
        target_id = f"{transformation['target_layer']}:{dataset}"
        nodes[source_id] = {
            "id": source_id,
            "type": "layer",
            "layer": transformation["source_layer"],
            "dataset": dataset,
        }
        nodes[target_id] = {
            "id": target_id,
            "type": "layer",
            "layer": transformation["target_layer"],
            "dataset": dataset,
        }
        edges.append(
            {
                "from": source_id,
                "to": target_id,
                "type": "transformation",
                "transformation_run_id": transformation["id"],
                "status": transformation["status"],
            }
        )
    return {
        "dataset": dataset,
        "nodes": list(nodes.values()),
        "edges": edges,
        "ingestion_batches": [dict(row) for row in batches],
        "transformations": [dict(row) for row in transformations],
    }


@router.get("/transformations", response_model=dict[str, Any])
def transformation_lineage(
    connection: Annotated[Connection, Depends(get_connection)],
    dataset: str | None = Query(None, pattern="^[a-z_]{1,64}$"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    filters = ["1 = 1"]
    params: dict[str, Any] = {}
    if dataset:
        filters.append("dataset_name = :dataset")
        params["dataset"] = dataset
    where = " AND ".join(filters)
    return page(
        connection,
        "SELECT id, dataset_name, source_batch_id, source_layer, target_layer, "
        "transformation_name, status, records_read, records_written, records_rejected, "
        "started_at, finished_at, error_detail FROM dataops.transformation_runs "
        f"WHERE {where} ORDER BY started_at DESC LIMIT :limit OFFSET :offset",
        f"SELECT count(*) FROM dataops.transformation_runs WHERE {where}",
        params,
        limit=limit,
        offset=offset,
    )
