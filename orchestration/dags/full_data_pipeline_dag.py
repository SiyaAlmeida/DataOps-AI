"""Scheduled end-to-end ingestion, Bronze, Silver and Gold workflow."""

from orchestration.config.default_args import configured_schedule
from orchestration.dags._common import make_dag, pipeline_params, task

with make_dag(
    "full_data_pipeline",
    "Run the complete source-to-warehouse pipeline with explicit validation gates.",
    configured_schedule("AIRFLOW_FULL_PIPELINE_SCHEDULE", "0 2 * * *"),
    pipeline_params(all_datasets=True),
) as dag:
    source_check = task("source_availability_check", "source_check", retries=0)
    ingestion = task("data_ingestion", "ingestion")
    ingestion_validation = task(
        "ingestion_validation",
        "ingestion_validate",
        {"batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}"},
        retries=0,
    )
    bronze_storage = task(
        "bronze_storage",
        "bronze_storage",
        {"batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}"},
    )
    bronze_validation = task(
        "bronze_validation",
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
    silver_transformation = task(
        "spark_silver_transformation", "spark_transform", retries=0
    )
    silver_validation = task("silver_validation", "silver_validate", retries=0)
    silver_quality = task(
        "silver_quality_check",
        "quality_check",
        {
            "quality_layer": "silver",
            "batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}",
        },
        retries=0,
    )
    gold_transformation = task("dbt_transformations", "dbt_run", retries=0)
    dbt_tests = task("dbt_data_quality_tests", "dbt_test", retries=0)
    gold_validation = task("gold_validation", "gold_validate", retries=0)
    gold_quality = task(
        "gold_quality_check",
        "quality_check",
        {
            "quality_layer": "gold",
            "batch_id": "{{ ti.xcom_pull(task_ids='data_ingestion')['batch_id'] }}",
        },
        retries=0,
    )
    completion = task("pipeline_completion", "complete", retries=0)

    (
        source_check
        >> ingestion
        >> ingestion_validation
        >> bronze_storage
        >> bronze_validation
        >> bronze_quality
        >> silver_transformation
        >> silver_validation
        >> silver_quality
        >> gold_transformation
        >> dbt_tests
        >> gold_validation
        >> gold_quality
        >> completion
    )
