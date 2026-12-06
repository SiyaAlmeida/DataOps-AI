"""Persistence for transformation runs and source-to-target batch lineage."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import Engine, text


class TransformationTracker:
    """Track layer execution and its source ingestion batch in PostgreSQL."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def is_processed(self, source_batch_id: UUID, dataset: str, target_layer: str) -> bool:
        with self.engine.connect() as connection:
            return bool(
                connection.execute(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM dataops.transformation_batch_lineage l "
                        "JOIN dataops.transformation_runs r ON r.id = l.transformation_run_id "
                        "WHERE l.source_batch_id = :batch AND l.dataset_name = :dataset "
                        "AND l.target_layer = :layer AND r.status IN ('succeeded', 'partial'))"
                    ),
                    {"batch": source_batch_id, "dataset": dataset, "layer": target_layer},
                ).scalar_one()
            )

    def start(
        self,
        dataset: str,
        source_batch_id: UUID | None,
        source_layer: str,
        target_layer: str,
        transformation_name: str,
    ) -> UUID:
        run_id = uuid4()
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO dataops.transformation_runs "
                    "(id, dataset_name, source_batch_id, source_layer, target_layer, transformation_name, status) "
                    "VALUES (:id, :dataset, :batch, :source, :target, :name, 'running')"
                ),
                {
                    "id": run_id, "dataset": dataset, "batch": source_batch_id,
                    "source": source_layer, "target": target_layer, "name": transformation_name,
                },
            )
        return run_id

    def finish(
        self,
        run_id: UUID,
        dataset: str,
        source_batch_id: UUID | None,
        target_layer: str,
        status: str,
        records_read: int,
        records_written: int,
        records_rejected: int,
        output_path: str | None,
        error: str | None = None,
    ) -> None:
        finished_at = datetime.now(UTC)
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE dataops.transformation_runs SET status = :status, records_read = :read, "
                    "records_written = :written, records_rejected = :rejected, finished_at = :finished, "
                    "error_detail = :error WHERE id = :id"
                ),
                {
                    "id": run_id, "status": status, "read": records_read, "written": records_written,
                    "rejected": records_rejected, "finished": finished_at, "error": error,
                },
            )
            if status in {"succeeded", "partial"}:
                connection.execute(
                    text(
                        "INSERT INTO dataops.transformation_batch_lineage "
                        "(id, transformation_run_id, source_batch_id, dataset_name, source_layer, target_layer, output_path) "
                        "VALUES (:id, :run, :batch, :dataset, :source, :target, :path) "
                        "ON CONFLICT (transformation_run_id, dataset_name, target_layer) DO UPDATE SET "
                        "output_path = EXCLUDED.output_path"
                    ),
                    {
                        "id": uuid4(), "run": run_id, "batch": source_batch_id, "dataset": dataset,
                        "source": "bronze" if target_layer == "silver" else "silver",
                        "target": target_layer, "path": output_path,
                    },
                )
