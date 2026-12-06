"""Scheduled or manually triggered source ingestion with Bronze verification."""

from orchestration.config.default_args import configured_schedule
from orchestration.dags._common import make_dag, pipeline_params, task

with make_dag(
    "source_ingestion",
    "Extract a configured source dataset and verify its idempotent Bronze batch.",
    configured_schedule("AIRFLOW_SOURCE_INGESTION_SCHEDULE"),
    pipeline_params(),
) as dag:
    source_check = task("source_availability_check", "source_check", retries=0)
    ingestion = task("data_ingestion", "ingestion")
    ingestion_validation = task(
        "ingestion_output_validation",
        "ingestion_validate",
        {"batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}"},
        retries=0,
    )
    bronze_storage = task(
        "bronze_storage_check",
        "bronze_storage",
        {"batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}"},
    )
    bronze_validation = task(
        "bronze_output_validation",
        "bronze_validate",
        {
            "batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}",
            "expected_records": "{{ ti.xcom_pull(task_ids='data_ingestion')['records_extracted'] }}",
        },
        retries=0,
    )
    bronze_quality = task(
        "bronze_quality_check",
        "quality_check",
        {
            "quality_layer": "bronze",
            "batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}",
        },
        retries=0,
    )
    (
        source_check
        >> ingestion
        >> ingestion_validation
        >> bronze_storage
        >> bronze_validation
        >> bronze_quality
    )
