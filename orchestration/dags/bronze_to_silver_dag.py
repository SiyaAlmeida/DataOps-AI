"""Incrementally clean pending Bronze batches into Silver Parquet."""

from orchestration.dags._common import make_dag, pipeline_params, task

with make_dag(
    "bronze_to_silver",
    "Run the incremental PySpark Silver transformation and validate Parquet outputs.",
    None,
    pipeline_params(dataset=""),
) as dag:
    bronze_check = task("identify_bronze_objects", "silver_precheck", retries=0)
    silver_transform = task("silver_transformation", "spark_transform", retries=0)
    silver_validation = task("silver_output_validation", "silver_validate", retries=0)
    silver_quality = task(
        "silver_quality_check", "quality_check", {"quality_layer": "silver"}, retries=0
    )
    bronze_check >> silver_transform >> silver_validation >> silver_quality
