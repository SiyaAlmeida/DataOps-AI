"""Validate the latest committed ingestion batch in the Bronze object store."""

from orchestration.dags._common import make_dag, pipeline_params, task

with make_dag(
    "bronze_ingestion",
    "Find the latest committed ingestion batch and validate its immutable Bronze objects.",
    None,
    pipeline_params(),
) as dag:
    identify_batch = task("identify_ingested_batch", "find_bronze_batch", retries=0)
    bronze_storage = task(
        "bronze_storage_check",
        "bronze_storage",
        {
            "batch_id": "{{ ti.xcom_pull(task_ids='identify_ingested_batch')['batch_id'] }}",
        },
    )
    bronze_validation = task(
        "bronze_output_validation",
        "bronze_validate",
        {
            "batch_id": "{{ ti.xcom_pull(task_ids='identify_ingested_batch')['batch_id'] }}",
            "expected_records": "{{ ti.xcom_pull(task_ids='identify_ingested_batch')['records_received'] }}",
        },
        retries=0,
    )
    bronze_quality = task(
        "bronze_quality_check",
        "quality_check",
        {
            "quality_layer": "bronze",
            "batch_id": "{{ ti.xcom_pull(task_ids='identify_ingested_batch')['batch_id'] }}",
        },
        retries=0,
    )
    identify_batch >> bronze_storage >> bronze_validation >> bronze_quality
