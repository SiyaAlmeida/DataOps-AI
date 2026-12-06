"""Shared DAG parameters and PythonOperator construction."""

from datetime import UTC, datetime
from typing import Any

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from orchestration.config.default_args import default_args
from orchestration.tasks.pipeline_tasks import run_task


def pipeline_params(
    dataset: str = "orders", all_datasets: bool = False
) -> dict[str, Any]:
    return {
        "source": Param(
            "postgres", type="string", enum=["csv", "json", "postgres", "api"]
        ),
        "dataset": Param(dataset, type="string"),
        "mode": Param("incremental", type="string", enum=["full", "incremental"]),
        "path": Param("", type="string"),
        "source_schema": Param("source", type="string"),
        "source_table": Param("", type="string"),
        "source_url_env": Param("INGEST_SOURCE_DATABASE_URL", type="string"),
        "delimiter": Param(",", type="string"),
        "encoding": Param("utf-8-sig", type="string"),
        "json_format": Param("auto", type="string", enum=["auto", "array", "jsonl"]),
        "batch_size": Param(1000, type="integer", minimum=1, maximum=100000),
        "lookback_seconds": Param(0, type="integer", minimum=0),
        "api_token_env": Param("INGEST_API_TOKEN", type="string"),
        "records_path": Param("", type="string"),
        "next_path": Param("", type="string"),
        "api_watermark_parameter": Param("", type="string"),
        "page_size": Param(100, type="integer", minimum=1, maximum=10000),
        "max_pages": Param(1000, type="integer", minimum=1, maximum=10000),
        "timeout": Param(20, type="number", minimum=0.1, maximum=600),
        "retries": Param(3, type="integer", minimum=0, maximum=10),
        "full": Param(False, type="boolean"),
        "all_datasets": Param(all_datasets, type="boolean"),
        "quality_enabled": Param(True, type="boolean"),
        "api_url": Param("", type="string"),
    }


def task(
    task_id: str,
    action: str,
    op_kwargs: dict[str, Any] | None = None,
    retries: int | None = None,
) -> PythonOperator:
    kwargs = {"action": action}
    if op_kwargs:
        kwargs.update(op_kwargs)
    operator_kwargs: dict[str, Any] = {
        "task_id": task_id,
        "python_callable": run_task,
        "op_kwargs": kwargs,
    }
    if retries is not None:
        operator_kwargs["retries"] = retries
    return PythonOperator(**operator_kwargs)


def make_dag(
    dag_id: str,
    description: str,
    schedule: str | None,
    params: dict[str, Any] | None = None,
    retries: int | None = None,
) -> DAG:
    return DAG(
        dag_id=dag_id,
        description=description,
        schedule=schedule,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=False,
        max_active_runs=1,
        max_active_tasks=2,
        default_args=default_args(retries),
        params=params or {},
        tags=["dataops", "local"],
    )
