"""Refresh Spark's current Silver snapshot, then build and validate dbt marts."""

from orchestration.dags._common import make_dag, task

with make_dag(
    "silver_to_gold",
    "Refresh the Spark Silver source snapshot, then build and test dbt marts.",
    None,
) as dag:
    bronze_check = task("identify_bronze_objects", "silver_precheck", retries=0)
    silver_transform = task("spark_silver_transformation", "spark_transform", retries=0)
    silver_validation = task("silver_validation", "silver_validate", retries=0)
    silver_quality = task(
        "silver_quality_check", "quality_check", {"quality_layer": "silver"}, retries=0
    )
    gold_transform = task("dbt_transformations", "dbt_run", retries=0)
    dbt_tests = task("dbt_data_quality_tests", "dbt_test", retries=0)
    gold_validation = task("gold_output_validation", "gold_validate", retries=0)
    gold_quality = task(
        "gold_quality_check", "quality_check", {"quality_layer": "gold"}, retries=0
    )
    (
        bronze_check
        >> silver_transform
        >> silver_validation
        >> silver_quality
        >> gold_transform
        >> dbt_tests
        >> gold_validation
        >> gold_quality
    )
