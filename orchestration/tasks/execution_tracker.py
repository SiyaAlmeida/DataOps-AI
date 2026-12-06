"""Persist application-level Airflow task attempts in the DataOps database."""

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Engine, text


class TaskExecutionTracker:
    """Track task attempts separately from Airflow's internal metadata database."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def start(
        self,
        context: dict[str, Any],
        dataset: str | None,
        batch_id: UUID | None = None,
    ) -> tuple[UUID, datetime]:
        started_at = datetime.now(UTC)
        dag = context["dag"]
        dag_run = context["dag_run"]
        task = context["task"]
        ti = context["ti"]
        execution_context = {
            "logical_date": str(context.get("logical_date")),
            "data_interval_start": str(context.get("data_interval_start")),
            "data_interval_end": str(context.get("data_interval_end")),
        }
        execution_id = uuid4()
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO dataops.airflow_task_executions "
                    "(id, dag_id, dag_run_id, task_id, try_number, dataset_name, batch_id, "
                    "started_at, status, retry_count, execution_context) "
                    "VALUES (:id, :dag_id, :run_id, :task_id, :try_number, :dataset, :batch_id, "
                    ":started_at, 'running', :retry_count, CAST(:context AS jsonb)) "
                    "ON CONFLICT (dag_id, dag_run_id, task_id, try_number) DO UPDATE SET "
                    "dataset_name = EXCLUDED.dataset_name, batch_id = EXCLUDED.batch_id, "
                    "started_at = EXCLUDED.started_at, finished_at = NULL, duration_seconds = NULL, "
                    "status = 'running', retry_count = EXCLUDED.retry_count, records_processed = 0, "
                    "error_detail = NULL, execution_context = EXCLUDED.execution_context, updated_at = now()"
                ),
                {
                    "id": execution_id,
                    "dag_id": dag.dag_id,
                    "run_id": dag_run.run_id,
                    "task_id": task.task_id,
                    "try_number": ti.try_number,
                    "dataset": dataset,
                    "batch_id": batch_id,
                    "started_at": started_at,
                    "retry_count": max(0, ti.try_number - 1),
                    "context": json.dumps(execution_context),
                },
            )
            execution_id = connection.execute(
                text(
                    "SELECT id FROM dataops.airflow_task_executions "
                    "WHERE dag_id = :dag_id AND dag_run_id = :run_id "
                    "AND task_id = :task_id AND try_number = :try_number"
                ),
                {
                    "dag_id": dag.dag_id,
                    "run_id": dag_run.run_id,
                    "task_id": task.task_id,
                    "try_number": ti.try_number,
                },
            ).scalar_one()
        return execution_id, started_at

    def finish(
        self,
        execution_id: UUID,
        started_at: datetime,
        status: str,
        records_processed: int = 0,
        error: str | None = None,
        batch_id: UUID | None = None,
    ) -> None:
        finished_at = datetime.now(UTC)
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE dataops.airflow_task_executions SET status = :status, "
                    "finished_at = :finished_at, "
                    "duration_seconds = EXTRACT(EPOCH FROM (:finished_at - :started_at)), "
                    "records_processed = :records_processed, error_detail = :error, "
                    "batch_id = COALESCE(:batch_id, batch_id), updated_at = now() "
                    "WHERE id = :id"
                ),
                {
                    "id": execution_id,
                    "status": status,
                    "started_at": started_at,
                    "finished_at": finished_at,
                    "records_processed": records_processed,
                    "error": error[:8000] if error else None,
                    "batch_id": batch_id,
                },
            )
