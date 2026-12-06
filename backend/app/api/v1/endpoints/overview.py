"""Actual-record dashboard summary."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends
from sqlalchemy import Connection

from backend.app.database import get_connection

router = APIRouter()


@router.get("", summary="Summarize pipeline, ingestion, quality, and CDC records")
def get_overview(
    connection: Annotated[Connection, Depends(get_connection)],
) -> dict[str, Any]:
    row = (
        connection.exec_driver_sql(
            """
        SELECT
          (SELECT count(*) FROM dataops.datasets) AS total_datasets,
          (SELECT count(*) FROM dataops.pipelines) AS total_pipelines,
          (SELECT count(*) FROM dataops.pipeline_runs WHERE status = 'succeeded') AS successful_pipeline_runs,
          (SELECT count(*) FROM dataops.pipeline_runs WHERE status = 'failed') AS failed_pipeline_runs,
          (SELECT count(*) FROM dataops.pipeline_runs WHERE status IN ('queued', 'running')) AS running_pipeline_runs,
          (SELECT count(*) FROM dataops.ingestion_batches) AS ingestion_batches,
          (SELECT coalesce(sum(records_loaded), 0) FROM dataops.ingestion_batches) AS records_ingested,
          (SELECT coalesce(sum(records_written), 0) FROM dataops.transformation_runs WHERE status IN ('succeeded', 'partial')) AS records_processed,
          (SELECT count(*) FROM dataops.quality_check_results) AS quality_checks,
          (SELECT count(*) FROM dataops.quality_check_results WHERE status IN ('failed', 'error')) AS failed_quality_checks,
          (SELECT count(*) FROM dataops.quality_issues WHERE status IN ('open', 'acknowledged')) AS open_issues,
          (SELECT count(*) FROM dataops.cdc_connectors WHERE upper(status) = 'RUNNING') AS active_cdc_connectors,
          (SELECT max(coalesce(finished_at, started_at)) FROM dataops.pipeline_runs WHERE status = 'succeeded') AS last_successful_pipeline_at,
          (SELECT count(*) FROM dataops.pipeline_runs) AS total_pipeline_runs
        """
        )
        .mappings()
        .one()
    )
    result = dict(row)
    result["pipeline_success_rate_pct"] = (
        round(
            100 * result["successful_pipeline_runs"] / result["total_pipeline_runs"], 2
        )
        if result["total_pipeline_runs"]
        else 0.0
    )
    return result
