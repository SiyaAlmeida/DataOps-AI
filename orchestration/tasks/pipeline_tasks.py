"""Airflow task adapters for the existing ingestion and medallion modules."""

import json
import logging
import os
import time
from argparse import Namespace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import requests
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from orchestration.tasks.execution_tracker import TaskExecutionTracker

logger = logging.getLogger(__name__)


class PermanentTaskError(RuntimeError):
    """An input/configuration error that should not be retried automatically."""


def _app_engine():
    from backend.app.database import engine

    return engine


def _configuration(context: dict[str, Any]) -> dict[str, Any]:
    values = dict(context.get("params") or {})
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf:
        values.update(dag_run.conf)
    return values


def _dataset(config: dict[str, Any]):
    from ingestion.config.source_config import get_dataset

    name = config.get("dataset")
    if not name:
        raise PermanentTaskError(
            "A dataset must be supplied through DAG params or dag_run.conf."
        )
    try:
        return get_dataset(str(name))
    except ValueError as exc:
        raise PermanentTaskError(f"Dataset {name!r} is not configured.") from exc


def stable_batch_id(dag_id: str, run_id: str, dataset: str) -> UUID:
    """Derive one ingestion batch identity per Airflow run and dataset."""
    return uuid5(NAMESPACE_URL, f"{dag_id}:{run_id}:{dataset}:ingestion-batch")


def _source_path(config: dict[str, Any], source: str) -> Path:
    dataset = _dataset(config)
    path = config.get("path")
    if not path:
        data_dir = os.getenv("INGEST_DATA_DIR")
        if data_dir:
            extension = "jsonl" if source == "json" else source
            path = Path(data_dir) / f"{dataset.name}.{extension}"
    if not path:
        raise PermanentTaskError(f"A file path is required for {source} ingestion.")
    return Path(path).expanduser().resolve()


def _check_source(config: dict[str, Any]) -> dict[str, Any]:
    source = str(config.get("source", "postgres")).lower()
    if source in {"csv", "json"}:
        path = _source_path(config, source)
        if not path.is_file():
            raise PermanentTaskError(f"Source file does not exist: {path}")
        return {"source": source, "available": True, "path": str(path)}
    if source == "postgres":
        from sqlalchemy import create_engine as make_engine

        source_url = os.getenv(
            str(config.get("source_url_env", "INGEST_SOURCE_DATABASE_URL"))
        )
        engine = (
            make_engine(source_url, pool_pre_ping=True) if source_url else _app_engine()
        )
        try:
            retries = min(max(int(config.get("retries", 3)), 0), 10)
            for attempt in range(retries + 1):
                try:
                    with engine.connect() as connection:
                        connection.execute(text("SELECT 1"))
                    return {"source": source, "available": True}
                except SQLAlchemyError as exc:
                    if attempt == retries:
                        raise RuntimeError(
                            f"PostgreSQL availability check failed ({type(exc).__name__})."
                        ) from None
                    time.sleep(min(2**attempt, 30))
        finally:
            if source_url:
                engine.dispose()
    if source == "api":
        url = config.get("api_url") or os.getenv("INGEST_API_URL")
        if not url:
            raise PermanentTaskError("API source requires api_url or INGEST_API_URL.")
        token = os.getenv(str(config.get("api_token_env", "INGEST_API_TOKEN")))
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        retries = min(max(int(config.get("retries", 3)), 0), 10)
        for attempt in range(retries + 1):
            try:
                with requests.get(
                    url,
                    headers=headers,
                    timeout=float(config.get("timeout", 20)),
                    stream=True,
                ) as response:
                    response.raise_for_status()
                    return {
                        "source": source,
                        "available": True,
                        "status_code": response.status_code,
                    }
            except requests.HTTPError as exc:
                status_code = (
                    exc.response.status_code if exc.response is not None else None
                )
                if status_code not in {429, 500, 502, 503, 504} or attempt == retries:
                    raise RuntimeError(
                        f"API availability check failed with HTTP {status_code}."
                    ) from None
            except requests.RequestException as exc:
                if attempt == retries:
                    raise RuntimeError(
                        f"API availability check failed ({type(exc).__name__})."
                    ) from None
            time.sleep(min(2**attempt, 30))
        raise RuntimeError("API availability retry loop exited unexpectedly.")
    raise PermanentTaskError(f"Unsupported source type: {source!r}")


def _ingest(config: dict[str, Any], context: dict[str, Any]) -> dict[str, Any]:
    from backend.app.database import engine
    from ingestion.loaders.base_loader import IngestionRunner
    from ingestion.run import create_source
    from processing.python.bronze.writer import BronzeBatchWriter
    from storage.object_store import ParquetObjectStore

    spec = _dataset(config)
    source_type = str(config.get("source", "postgres")).lower()
    path = _source_path(config, source_type) if source_type in {"csv", "json"} else None
    args = Namespace(
        source=source_type,
        dataset=spec.name,
        mode=str(config.get("mode", "incremental")),
        path=path,
        delimiter=str(config.get("delimiter", ",")),
        encoding=str(config.get("encoding", "utf-8-sig")),
        json_format=str(config.get("json_format", "auto")),
        source_schema=str(config.get("source_schema", "source")),
        source_table=config.get("source_table"),
        source_url_env=str(config.get("source_url_env", "INGEST_SOURCE_DATABASE_URL")),
        api_url=config.get("api_url") or os.getenv("INGEST_API_URL"),
        api_token_env=str(config.get("api_token_env", "INGEST_API_TOKEN")),
        records_path=config.get("records_path") or os.getenv("INGEST_API_RECORDS_PATH"),
        next_path=config.get("next_path") or os.getenv("INGEST_API_NEXT_PATH"),
        api_watermark_parameter=config.get("api_watermark_parameter")
        or os.getenv("INGEST_API_WATERMARK_PARAMETER"),
        page_size=int(config.get("page_size", 100)),
        max_pages=int(config.get("max_pages", 1000)),
        timeout=float(config.get("timeout", 20)),
        retries=int(config.get("retries", 3)),
        batch_size=int(config.get("batch_size", 1000)),
        lookback_seconds=int(config.get("lookback_seconds", 0)),
    )
    dag = context["dag"]
    dag_run = context["dag_run"]
    execution_key = f"{dag.dag_id}:{dag_run.run_id}:{spec.name}"
    stable_id = stable_batch_id(dag.dag_id, dag_run.run_id, spec.name)
    with engine.connect() as connection:
        completed_batch = (
            connection.execute(
                text(
                    "SELECT status, records_received, records_loaded, records_updated, "
                    "records_rejected, records_skipped, watermark_before, watermark_after "
                    "FROM dataops.ingestion_batches WHERE id = :batch_id"
                ),
                {"batch_id": stable_id},
            )
            .mappings()
            .one_or_none()
        )
    if completed_batch and completed_batch["status"] in {"succeeded", "partial"}:
        return {
            "status": completed_batch["status"],
            "batch_id": str(stable_id),
            "records_extracted": completed_batch["records_received"],
            "records_inserted": completed_batch["records_loaded"],
            "records_updated": completed_batch["records_updated"],
            "records_rejected": completed_batch["records_rejected"],
            "records_skipped": completed_batch["records_skipped"],
            "watermark_before": completed_batch["watermark_before"],
            "watermark_after": completed_batch["watermark_after"],
        }
    source, owned_engine, source_context = create_source(args, spec)
    try:
        source_context.update(
            {
                "airflow_dag_id": dag.dag_id,
                "airflow_run_id": dag_run.run_id,
                "logical_date": str(context.get("logical_date")),
                "data_interval_start": str(context.get("data_interval_start")),
                "data_interval_end": str(context.get("data_interval_end")),
            }
        )
        runner = IngestionRunner(engine)
        ids = runner.tracker.start(
            source_type, spec, args.mode, source_context, execution_key=execution_key
        )
        store = ParquetObjectStore()
        store.ensure_bucket()
        logical_date = context.get("logical_date")
        if isinstance(logical_date, datetime):
            ingestion_timestamp = logical_date
        elif logical_date:
            ingestion_timestamp = datetime.fromisoformat(str(logical_date))
        else:
            ingestion_timestamp = datetime.now(UTC)
        if ingestion_timestamp.tzinfo is None:
            ingestion_timestamp = ingestion_timestamp.replace(tzinfo=UTC)
        writer = BronzeBatchWriter(
            store,
            spec.name,
            source_type,
            ids["batch_id"],
            ingestion_date=ingestion_timestamp.date().isoformat(),
            batch_size=args.batch_size,
            ingested_at=ingestion_timestamp,
        )
        result = runner.run(
            source,
            source_type,
            spec,
            mode=args.mode,
            lookback_seconds=args.lookback_seconds,
            source_context=source_context,
            bronze_writer=writer,
            batch_ids=ids,
        )
        return result
    finally:
        if owned_engine is not None:
            owned_engine.dispose()


def _validate_ingestion(config: dict[str, Any], batch_id: str | None) -> dict[str, Any]:
    if not batch_id:
        raise RuntimeError("The ingestion task did not return a batch ID.")
    with _app_engine().connect() as connection:
        row = (
            connection.execute(
                text(
                    "SELECT b.status, b.records_received, b.records_loaded, b.records_updated, "
                    "b.records_rejected, b.records_skipped "
                    "FROM dataops.ingestion_batches b WHERE b.id = :batch_id"
                ),
                {"batch_id": UUID(batch_id)},
            )
            .mappings()
            .one_or_none()
        )
    if row is None:
        raise RuntimeError(f"Ingestion batch {batch_id} was not persisted.")
    if row["status"] not in {"succeeded", "partial"}:
        raise RuntimeError(
            f"Ingestion batch {batch_id} ended with status {row['status']!r}."
        )
    return {"batch_id": batch_id, **dict(row)}


def _storage():
    from storage.object_store import ParquetObjectStore

    store = ParquetObjectStore()
    store.ensure_bucket()
    if not store.check_connection():
        raise RuntimeError("Configured medallion storage is unavailable.")
    return store


def _validate_bronze(
    dataset: str, batch_id: str, expected_records: int | None = None
) -> dict[str, Any]:
    store = _storage()
    objects = [
        path
        for path in store.list_parquet("bronze", dataset)
        if f"/batch_id={batch_id}/" in f"/{path}/"
    ]
    records = sum(len(store.read_records(path)) for path in objects)
    if expected_records is not None and records != int(expected_records):
        raise RuntimeError(
            f"Bronze batch {batch_id} contains {records} records; ingestion metadata reports {expected_records}."
        )
    if expected_records and not objects:
        raise RuntimeError(
            f"Bronze objects are missing for ingestion batch {batch_id}."
        )
    return {"batch_id": batch_id, "objects": len(objects), "records": records}


def _find_latest_batch(dataset: str) -> dict[str, Any]:
    with _app_engine().connect() as connection:
        row = (
            connection.execute(
                text(
                    "SELECT b.id, b.records_received FROM dataops.ingestion_batches b "
                    "JOIN dataops.datasets d ON d.id = b.dataset_id "
                    "WHERE d.name = :dataset AND b.status IN ('succeeded', 'partial') "
                    "ORDER BY b.started_at DESC LIMIT 1"
                ),
                {"dataset": dataset},
            )
            .mappings()
            .one_or_none()
        )
    if row is None:
        raise RuntimeError(
            f"No successful or partial ingestion batch exists for dataset {dataset!r}."
        )
    return {
        "batch_id": str(row["id"]),
        "records_received": row["records_received"],
        "dataset": dataset,
    }


def _silver_precheck(dataset: str | None = None) -> dict[str, Any]:
    store = _storage()
    datasets = (
        [dataset]
        if dataset
        else [
            "customers",
            "products",
            "orders",
            "order_items",
            "payments",
            "inventory",
            "shipments",
            "returns",
        ]
    )
    objects = [path for name in datasets for path in store.list_parquet("bronze", name)]
    return {"datasets": datasets, "bronze_objects": len(objects)}


def _run_silver(config: dict[str, Any], all_datasets: bool = False) -> dict[str, int]:
    from processing.python.silver.pipeline import SilverPipeline

    dataset = None if all_datasets else (config.get("dataset") or None)
    return SilverPipeline(_storage(), _app_engine()).run(
        dataset=dataset, full=bool(config.get("full", False))
    )


def _validate_silver(
    dataset: str | None = None,
    expected_written: int | None = None,
) -> dict[str, Any]:
    store = _storage()
    datasets = (
        [dataset]
        if dataset
        else [
            "customers",
            "products",
            "orders",
            "order_items",
            "payments",
            "inventory",
            "shipments",
            "returns",
        ]
    )
    paths = [path for name in datasets for path in store.list_parquet("silver", name)]
    records = sum(len(store.read_records(path)) for path in paths)
    if expected_written is not None and records < int(expected_written):
        raise RuntimeError(
            f"Silver contains {records} records; current transformation reports {expected_written} written."
        )
    return {"datasets": datasets, "objects": len(paths), "records": records}


def _run_gold() -> dict[str, int]:
    from processing.python.gold.pipeline import GoldPipeline

    return GoldPipeline(_storage(), _app_engine()).run()


def _validate_gold(expected_counts: dict[str, Any] | None = None) -> dict[str, int]:
    table_names = (
        "dim_customers",
        "dim_products",
        "fact_orders",
        "fact_payments",
        "sales_summary",
        "customer_purchasing_summary",
        "payment_status_summary",
    )
    counts = {}
    with _app_engine().connect() as connection:
        for table_name in table_names:
            counts[table_name] = connection.execute(
                text(f"SELECT count(*) FROM dbt_marts.{table_name}")
            ).scalar_one()
    if expected_counts:
        mismatches = {
            name: {"expected": expected_counts[name], "actual": counts[name]}
            for name in table_names
            if name in expected_counts and int(expected_counts[name]) != counts[name]
        }
        if mismatches:
            raise RuntimeError(
                f"Gold warehouse counts do not match the published snapshot: {mismatches}"
            )
    return counts


def _run_spark(config: dict[str, Any]) -> dict[str, int]:
    from processing.spark.jobs.bronze_to_silver import run

    dataset = None if config.get("all_datasets") else (config.get("dataset") or None)
    return run(dataset=dataset, full=bool(config.get("full", False)))


def _run_dbt(
    command: str,
    select: str | None = None,
    batch_id: UUID | None = None,
    execution_ref: str | None = None,
) -> dict[str, Any]:
    from processing.dbt.run_dbt import run_dbt

    try:
        output = run_dbt(command, select)
    except RuntimeError:
        if command == "test":
            from data_quality.integrations.dbt_quality import persist_dbt_test_results

            try:
                persist_dbt_test_results(_app_engine(), batch_id, execution_ref)
            except FileNotFoundError:
                logger.warning(
                    "No dbt test artifact was available to collect after command failure."
                )
        raise
    if command == "test":
        from data_quality.integrations.dbt_quality import persist_dbt_test_results

        collected = persist_dbt_test_results(_app_engine(), batch_id, execution_ref)
        return {"command": command, "status": collected["status"], **collected}
    return {"command": command, "status": "succeeded", "output_tail": output[-1000:]}


def _record_count(result: Any) -> int:
    if not isinstance(result, dict):
        return 0
    for key in (
        "records_extracted",
        "records_read",
        "silver_records_read",
        "written",
        "records",
        "records_received",
        "events_found",
        "batches",
    ):
        value = result.get(key)
        if isinstance(value, int):
            return value
    table_counts = [value for value in result.values() if isinstance(value, int)]
    if table_counts:
        return sum(table_counts)
    return 0


def run_task(action: str, **context: Any) -> Any:
    """Run one task action with durable start, completion, duration and error metadata."""
    config = _configuration(context)
    dataset = str(config["dataset"]) if config.get("dataset") else None
    batch_value = context.get("batch_id") or config.get("batch_id")
    batch_id = UUID(str(batch_value)) if batch_value else None
    tracker = TaskExecutionTracker(_app_engine())
    execution_id, started_at = tracker.start(context, dataset, batch_id)
    try:
        if action == "source_check":
            result = _check_source(config)
        elif action == "ingestion":
            result = _ingest(config, context)
        elif action == "ingestion_validate":
            result = _validate_ingestion(
                config, str(batch_value) if batch_value else None
            )
        elif action == "bronze_storage":
            if not dataset or not batch_value:
                raise RuntimeError("Bronze validation requires dataset and batch_id.")
            _storage()
            result = {"batch_id": str(batch_value), "storage_available": True}
        elif action == "bronze_validate":
            if not dataset or not batch_value:
                raise RuntimeError("Bronze validation requires dataset and batch_id.")
            expected_records = context.get(
                "expected_records", config.get("expected_records")
            )
            result = _validate_bronze(dataset, str(batch_value), expected_records)
        elif action == "find_bronze_batch":
            if not dataset:
                raise PermanentTaskError("Dataset is required to find a Bronze batch.")
            result = _find_latest_batch(dataset)
        elif action == "silver_precheck":
            result = _silver_precheck(dataset)
        elif action == "gold_precheck":
            store = _storage()
            paths = [
                store.list_parquet("silver", name)
                for name in (
                    "customers",
                    "products",
                    "orders",
                    "order_items",
                    "payments",
                    "inventory",
                    "shipments",
                    "returns",
                )
            ]
            result = {"silver_objects": sum(len(items) for items in paths)}
        elif action == "silver_transform":
            result = _run_silver(config, bool(config.get("all_datasets", False)))
        elif action == "silver_validate":
            ti = context["ti"]
            silver_result = ti.xcom_pull(task_ids="spark_silver_transformation")
            if silver_result is None:
                silver_result = ti.xcom_pull(task_ids="silver_transformation")
            result = _validate_silver(
                dataset if not config.get("all_datasets") else None,
                silver_result.get("written")
                if isinstance(silver_result, dict)
                else None,
            )
        elif action == "gold_transform":
            result = _run_gold()
        elif action == "spark_transform":
            result = _run_spark(config)
        elif action == "dbt_run":
            result = _run_dbt("run", config.get("dbt_select"))
        elif action == "dbt_test":
            execution_ref = f"{context['dag'].dag_id}:{context['dag_run'].run_id}"
            result = _run_dbt("test", config.get("dbt_select"), batch_id, execution_ref)
        elif action == "quality_check":
            from data_quality.integrations.airflow_quality import run_quality_check

            if not config.get("quality_enabled", True):
                result = {
                    "status": "disabled",
                    "layer": config.get("quality_layer", context.get("quality_layer")),
                }
            else:
                result = run_quality_check(
                    _app_engine(),
                    str(config.get("quality_layer", context.get("quality_layer"))),
                    dataset or "",
                    batch_id=batch_id,
                    pipeline_execution_ref=(
                        f"{context['dag'].dag_id}:{context['dag_run'].run_id}"
                    ),
                )
        elif action == "pipeline_observability":
            from data_quality.engine.pipeline_monitor import monitor_pipeline

            result = monitor_pipeline(
                _app_engine(),
                f"{context['dag'].dag_id}:{context['dag_run'].run_id}",
            )
        elif action == "cdc_health":
            from streaming.monitoring import check_cdc_health

            result = check_cdc_health(_app_engine())
            if result["status"] == "failed":
                raise RuntimeError(
                    f"CDC connector/broker health check failed: {result}"
                )
        elif action == "gold_validate":
            ti = context["ti"]
            gold_result = ti.xcom_pull(task_ids="dbt_transformations")
            if gold_result is None:
                gold_result = ti.xcom_pull(task_ids="gold_transformation")
            result = _validate_gold(
                gold_result if isinstance(gold_result, dict) else None
            )
        elif action == "complete":
            result = {
                "status": "succeeded",
                "dag_id": context["dag"].dag_id,
                "dag_run_id": context["dag_run"].run_id,
            }
        elif action == "health_monitor":
            result = _monitor_airflow_health(context)
        else:
            raise PermanentTaskError(f"Unknown orchestration task action {action!r}.")
        result_batch_id = (
            UUID(str(result["batch_id"]))
            if isinstance(result, dict) and result.get("batch_id")
            else batch_id
        )
        tracker.finish(
            execution_id,
            started_at,
            "succeeded",
            _record_count(result),
            batch_id=result_batch_id,
        )
        logger.info(
            json.dumps(
                {
                    "event": "airflow_task_action_completed",
                    "action": action,
                    "dataset": dataset,
                    "batch_id": str(result_batch_id) if result_batch_id else None,
                    "records_processed": _record_count(result),
                },
                separators=(",", ":"),
            )
        )
        return result
    except Exception as exc:
        failure_batch_id = batch_id
        if action == "ingestion" and dataset:
            dag_run = context.get("dag_run")
            dag = context.get("dag")
            if dag_run and dag:
                failure_batch_id = stable_batch_id(dag.dag_id, dag_run.run_id, dataset)
        try:
            tracker.finish(
                execution_id,
                started_at,
                "failed",
                error=f"{type(exc).__name__}: {exc}",
                batch_id=failure_batch_id,
            )
        except Exception:
            logger.exception(
                "Could not persist Airflow task failure metadata for action %s", action
            )
        logger.exception(
            json.dumps(
                {
                    "event": "airflow_task_action_failed",
                    "action": action,
                    "dataset": dataset,
                    "batch_id": str(failure_batch_id) if failure_batch_id else None,
                    "error_type": type(exc).__name__,
                },
                separators=(",", ":"),
            )
        )
        raise


def _monitor_airflow_health(context: dict[str, Any]) -> dict[str, Any]:
    from airflow.models import DagRun, TaskInstance
    from airflow.models.dagmodel import DagModel
    from airflow.utils.session import create_session

    now = datetime.now(UTC)
    lookback = timedelta(hours=int(os.getenv("AIRFLOW_HEALTH_LOOKBACK_HOURS", "24")))
    stale_after = timedelta(minutes=int(os.getenv("AIRFLOW_STALE_TASK_MINUTES", "60")))
    retry_threshold = int(os.getenv("AIRFLOW_RETRY_ALERT_COUNT", "3"))
    monitor_id = uuid4()
    started_at = now
    events: list[dict[str, Any]] = []
    with create_session() as session:
        failed_runs = (
            session.query(DagRun)
            .filter(DagRun.state == "failed", DagRun.start_date >= now - lookback)
            .all()
        )
        for run in failed_runs:
            events.append(
                {
                    "type": "failed_dag_run",
                    "severity": "critical",
                    "dag_id": run.dag_id,
                    "dag_run_id": run.run_id,
                    "details": {"state": run.state},
                }
            )
        task_rows = (
            session.query(TaskInstance)
            .filter(TaskInstance.start_date >= now - lookback)
            .all()
        )
        for task_instance in task_rows:
            if task_instance.state == "failed":
                events.append(
                    {
                        "type": "failed_task",
                        "severity": "critical",
                        "dag_id": task_instance.dag_id,
                        "dag_run_id": task_instance.run_id,
                        "task_id": task_instance.task_id,
                        "details": {
                            "state": task_instance.state,
                            "try_number": task_instance.try_number,
                        },
                    }
                )
            if task_instance.state == "up_for_retry" or (
                task_instance.state == "failed"
                and task_instance.try_number >= retry_threshold
            ):
                events.append(
                    {
                        "type": "repeated_retries",
                        "severity": "warning",
                        "dag_id": task_instance.dag_id,
                        "dag_run_id": task_instance.run_id,
                        "task_id": task_instance.task_id,
                        "details": {
                            "state": task_instance.state,
                            "try_number": task_instance.try_number,
                        },
                    }
                )
            if (
                task_instance.state == "running"
                and task_instance.start_date
                and task_instance.start_date < now - stale_after
            ):
                events.append(
                    {
                        "type": "long_running_task",
                        "severity": "warning",
                        "dag_id": task_instance.dag_id,
                        "dag_run_id": task_instance.run_id,
                        "task_id": task_instance.task_id,
                        "details": {
                            "started_at": task_instance.start_date.isoformat(),
                            "stale_after_minutes": int(
                                stale_after.total_seconds() // 60
                            ),
                        },
                    }
                )
        scheduled_dags = (
            session.query(DagModel)
            .filter(
                DagModel.is_active.is_(True),
                DagModel.next_dagrun_create_after.is_not(None),
            )
            .all()
        )
        grace = timedelta(
            minutes=int(os.getenv("AIRFLOW_MISSING_RUN_GRACE_MINUTES", "30"))
        )
        for dag_model in scheduled_dags:
            next_run = dag_model.next_dagrun_create_after
            if next_run and next_run < now - grace:
                events.append(
                    {
                        "type": "missing_expected_execution",
                        "severity": "warning",
                        "dag_id": dag_model.dag_id,
                        "details": {
                            "next_dagrun_create_after": next_run.isoformat(),
                            "grace_minutes": int(grace.total_seconds() // 60),
                        },
                    }
                )

    run_id = context["dag_run"].run_id
    engine = _app_engine()
    with engine.connect() as connection:
        stale_pipeline_runs = (
            connection.execute(
                text(
                    "SELECT id, pipeline_id, started_at FROM dataops.pipeline_runs "
                    "WHERE status = 'running' AND started_at < :cutoff"
                ),
                {"cutoff": now - stale_after},
            )
            .mappings()
            .all()
        )
        stale_batches = (
            connection.execute(
                text(
                    "SELECT id, dataset_id, started_at FROM dataops.ingestion_batches "
                    "WHERE status = 'running' AND started_at < :cutoff"
                ),
                {"cutoff": now - stale_after},
            )
            .mappings()
            .all()
        )
        stale_airflow_tasks = (
            connection.execute(
                text(
                    "SELECT id, dag_id, dag_run_id, task_id, started_at "
                    "FROM dataops.airflow_task_executions "
                    "WHERE status = 'running' AND started_at < :cutoff"
                ),
                {"cutoff": now - stale_after},
            )
            .mappings()
            .all()
        )
    for row in stale_pipeline_runs:
        events.append(
            {
                "type": "stale_application_pipeline_run",
                "severity": "critical",
                "details": {
                    "pipeline_run_id": str(row["id"]),
                    "pipeline_id": str(row["pipeline_id"]),
                    "started_at": row["started_at"].isoformat(),
                },
            }
        )
    for row in stale_batches:
        events.append(
            {
                "type": "stale_ingestion_batch",
                "severity": "critical",
                "details": {
                    "batch_id": str(row["id"]),
                    "dataset_id": str(row["dataset_id"]) if row["dataset_id"] else None,
                    "started_at": row["started_at"].isoformat(),
                },
            }
        )
    for row in stale_airflow_tasks:
        events.append(
            {
                "type": "stale_application_airflow_task",
                "severity": "critical",
                "dag_id": row["dag_id"],
                "dag_run_id": row["dag_run_id"],
                "task_id": row["task_id"],
                "details": {
                    "execution_id": str(row["id"]),
                    "started_at": row["started_at"].isoformat(),
                },
            }
        )
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO dataops.airflow_health_monitor_runs "
                "(id, dag_run_id, started_at, finished_at, status, events_found) "
                "VALUES (:id, :run_id, :started_at, :finished_at, 'succeeded', :events)"
            ),
            {
                "id": monitor_id,
                "run_id": run_id,
                "started_at": started_at,
                "finished_at": datetime.now(UTC),
                "events": len(events),
            },
        )
        for event in events:
            connection.execute(
                text(
                    "INSERT INTO dataops.airflow_health_events "
                    "(id, monitor_run_id, check_type, severity, dag_id, dag_run_id, task_id, "
                    "observed_at, details) "
                    "VALUES (:id, :monitor_id, :type, :severity, :dag_id, :dag_run_id, :task_id, "
                    ":observed_at, CAST(:details AS jsonb))"
                ),
                {
                    "id": uuid4(),
                    "monitor_id": monitor_id,
                    "type": event["type"],
                    "severity": event["severity"],
                    "dag_id": event.get("dag_id"),
                    "dag_run_id": event.get("dag_run_id"),
                    "task_id": event.get("task_id"),
                    "observed_at": now,
                    "details": json.dumps(event["details"], default=str),
                },
            )
    logger.info(
        json.dumps(
            {
                "event": "airflow_health_scan_completed",
                "monitor_run_id": str(monitor_id),
                "events_found": len(events),
            },
            separators=(",", ":"),
        )
    )
    return {"monitor_run_id": str(monitor_id), "events_found": len(events)}
