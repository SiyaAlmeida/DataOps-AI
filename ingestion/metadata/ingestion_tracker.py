"""Create and finalize pipeline-run, batch, and rejected-record metadata."""

import json
from datetime import UTC, datetime
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from sqlalchemy import Engine, text

from ingestion.config.source_config import DatasetSpec
from ingestion.watermark.watermark_repository import WatermarkRepository


class IngestionTracker:
    """Write auditable ingestion metadata using the Phase 2 metadata schema."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def start(
        self,
        source_type: str,
        dataset: DatasetSpec,
        mode: str,
        source_context: dict[str, Any] | None = None,
        execution_key: str | None = None,
    ) -> dict[str, UUID]:
        data_source_id, dataset_id, pipeline_id = uuid4(), uuid4(), uuid4()
        run_id = uuid5(NAMESPACE_URL, f"{execution_key}:pipeline-run") if execution_key else uuid4()
        batch_id = uuid5(NAMESPACE_URL, f"{execution_key}:ingestion-batch") if execution_key else uuid4()
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO dataops.data_sources "
                    "(id, name, source_type, connection_config) "
                    "VALUES (:id, :name, :type, CAST(:config AS jsonb)) "
                    "ON CONFLICT (name) DO UPDATE SET source_type = EXCLUDED.source_type, updated_at = now()"
                ),
                {
                    "id": data_source_id,
                    "name": f"ingestion:{source_type}",
                    "type": source_type,
                    "config": json.dumps(source_context or {}),
                },
            )
            data_source_id = connection.execute(
                text("SELECT id FROM dataops.data_sources WHERE name = :name"),
                {"name": f"ingestion:{source_type}"},
            ).scalar_one()
            connection.execute(
                text(
                    "INSERT INTO dataops.datasets (id, data_source_id, name, schema_name, table_name) "
                    "VALUES (:id, :source_id, :name, :schema, :table) "
                    "ON CONFLICT (schema_name, table_name) DO UPDATE SET data_source_id = EXCLUDED.data_source_id, "
                    "name = EXCLUDED.name, updated_at = now()"
                ),
                {
                    "id": dataset_id, "source_id": data_source_id, "name": dataset.name,
                    "schema": dataset.schema, "table": dataset.table,
                },
            )
            dataset_id = connection.execute(
                text(
                    "SELECT id FROM dataops.datasets WHERE schema_name = :schema AND table_name = :table"
                ),
                {"schema": dataset.schema, "table": dataset.table},
            ).scalar_one()
            pipeline_name = f"ingest:{source_type}:{dataset.name}"
            connection.execute(
                text(
                    "INSERT INTO dataops.pipelines (id, name, description) VALUES (:id, :name, :description) "
                    "ON CONFLICT (name) DO UPDATE SET updated_at = now()"
                ),
                {"id": pipeline_id, "name": pipeline_name, "description": f"{mode} ingestion for {dataset.name}"},
            )
            pipeline_id = connection.execute(
                text("SELECT id FROM dataops.pipelines WHERE name = :name"),
                {"name": pipeline_name},
            ).scalar_one()
            started_at = datetime.now(UTC)
            connection.execute(
                text(
                    "INSERT INTO dataops.pipeline_runs "
                    "(id, pipeline_id, status, started_at, run_context) "
                    "VALUES (:id, :pipeline_id, 'running', :started_at, CAST(:context AS jsonb)) "
                    "ON CONFLICT (id) DO UPDATE SET status = 'running', started_at = EXCLUDED.started_at, "
                    "finished_at = NULL, rows_read = 0, rows_written = 0, records_rejected = 0, "
                    "records_skipped = 0, error_message = NULL, run_context = EXCLUDED.run_context, "
                    "updated_at = now()"
                ),
                {
                    "id": run_id, "pipeline_id": pipeline_id, "started_at": started_at,
                    "context": json.dumps(source_context or {}),
                },
            )
            connection.execute(
                text(
                    "INSERT INTO dataops.ingestion_batches "
                    "(id, data_source_id, dataset_id, pipeline_run_id, status, started_at, ingestion_mode, source_context) "
                    "VALUES (:id, :source_id, :dataset_id, :run_id, 'running', :started_at, :mode, CAST(:context AS jsonb)) "
                    "ON CONFLICT (id) DO UPDATE SET data_source_id = EXCLUDED.data_source_id, "
                    "dataset_id = EXCLUDED.dataset_id, pipeline_run_id = EXCLUDED.pipeline_run_id, "
                    "status = 'running', started_at = EXCLUDED.started_at, finished_at = NULL, "
                    "records_received = 0, records_loaded = 0, records_updated = 0, "
                    "records_rejected = 0, records_skipped = 0, watermark_before = NULL, "
                    "watermark_after = NULL, error_detail = NULL, ingestion_mode = EXCLUDED.ingestion_mode, "
                    "source_context = EXCLUDED.source_context, updated_at = now()"
                ),
                {
                    "id": batch_id, "source_id": data_source_id, "dataset_id": dataset_id,
                    "run_id": run_id, "started_at": started_at, "mode": mode,
                    "context": json.dumps(source_context or {}),
                },
            )
            connection.execute(
                text("DELETE FROM dataops.rejected_records WHERE ingestion_batch_id = :batch_id"),
                {"batch_id": batch_id},
            )
        return {
            "data_source_id": data_source_id, "dataset_id": dataset_id, "pipeline_id": pipeline_id,
            "run_id": run_id, "batch_id": batch_id,
        }

    def reject(
        self,
        batch_id: UUID,
        dataset_id: UUID,
        payload: Any,
        reason: str,
        locator: str,
    ) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO dataops.rejected_records "
                    "(id, ingestion_batch_id, dataset_id, record_key, payload, rejection_reason, source_locator) "
                    "VALUES (:id, :batch_id, :dataset_id, :key, CAST(:payload AS jsonb), :reason, :locator)"
                ),
                {
                    "id": uuid4(), "batch_id": batch_id, "dataset_id": dataset_id,
                    "key": str(payload.get("id")) if isinstance(payload, dict) and payload.get("id") is not None else None,
                    "payload": json.dumps(payload, default=str), "reason": reason, "locator": locator,
                },
            )

    def progress(
        self,
        ids: dict[str, UUID],
        extracted: int,
        inserted: int,
        updated: int,
        rejected: int,
        skipped: int,
    ) -> None:
        """Persist durable counters while a batch is running."""
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE dataops.ingestion_batches SET records_received = :extracted, "
                    "records_loaded = :inserted, records_updated = :updated, "
                    "records_rejected = :rejected, records_skipped = :skipped, updated_at = now() "
                    "WHERE id = :id AND status = 'running'"
                ),
                {
                    "id": ids["batch_id"], "extracted": extracted, "inserted": inserted,
                    "updated": updated, "rejected": rejected, "skipped": skipped,
                },
            )
            connection.execute(
                text(
                    "UPDATE dataops.pipeline_runs SET rows_read = :extracted, "
                    "rows_written = :written, records_rejected = :rejected, "
                    "records_skipped = :skipped, run_context = jsonb_build_object("
                    "'records_updated', :updated), updated_at = now() "
                    "WHERE id = :id AND status = 'running'"
                ),
                {
                    "id": ids["run_id"], "extracted": extracted, "written": inserted + updated,
                    "rejected": rejected, "skipped": skipped, "updated": updated,
                },
            )

    def finish(
        self,
        ids: dict[str, UUID],
        status: str,
        extracted: int,
        inserted: int,
        updated: int,
        rejected: int,
        skipped: int,
        watermark_before: str | None,
        watermark_after: str | None,
        error: str | None = None,
        watermark_dataset_id: UUID | None = None,
        watermark_key: str = "updated_at",
        watermark_cursor: dict[str, Any] | None = None,
    ) -> None:
        finished_at = datetime.now(UTC)
        with self.engine.begin() as connection:
            if watermark_dataset_id and watermark_cursor:
                WatermarkRepository(self.engine).set_in_transaction(
                    connection, watermark_dataset_id, watermark_key, watermark_cursor
                )
            connection.execute(
                text(
                    "UPDATE dataops.pipeline_runs SET status = :status, finished_at = :finished, "
                    "rows_read = :extracted, rows_written = :written, records_rejected = :rejected, "
                    "records_skipped = :skipped, error_message = :error, "
                    "run_context = jsonb_build_object('records_updated', :updated, "
                    "'watermark_before', CAST(:before AS text), "
                    "'watermark_after', CAST(:after AS text)), updated_at = now() "
                    "WHERE id = :id"
                ),
                {
                    "id": ids["run_id"], "status": status, "finished": finished_at,
                    "extracted": extracted, "written": inserted + updated, "rejected": rejected,
                    "skipped": skipped, "error": error, "updated": updated,
                    "before": watermark_before, "after": watermark_after,
                },
            )
            connection.execute(
                text(
                    "UPDATE dataops.ingestion_batches SET status = :status, finished_at = :finished, "
                    "records_received = :extracted, records_loaded = :loaded, records_updated = :updated, "
                    "records_rejected = :rejected, records_skipped = :skipped, watermark_before = :before, "
                    "watermark_after = :after, error_detail = :error, updated_at = now() WHERE id = :id"
                ),
                {
                    "id": ids["batch_id"], "status": "partial" if status == "partial" else status,
                    "finished": finished_at, "extracted": extracted, "loaded": inserted,
                    "updated": updated, "rejected": rejected, "skipped": skipped,
                    "before": watermark_before, "after": watermark_after, "error": error,
                },
            )
