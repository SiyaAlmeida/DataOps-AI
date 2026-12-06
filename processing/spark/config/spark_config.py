"""Resource-conscious Spark session configuration for local and Airflow jobs."""

import os
from typing import Any


def spark_settings(app_name: str = "dataops-medallion") -> dict[str, Any]:
    return {
        "spark.app.name": app_name,
        "spark.master": os.getenv("SPARK_MASTER", "local[2]"),
        "spark.sql.shuffle.partitions": os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"),
        "spark.default.parallelism": os.getenv("SPARK_DEFAULT_PARALLELISM", "2"),
        "spark.driver.memory": os.getenv("SPARK_DRIVER_MEMORY", "2g"),
        "spark.executor.memory": os.getenv("SPARK_EXECUTOR_MEMORY", "2g"),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.ui.enabled": os.getenv("SPARK_UI_ENABLED", "false").lower(),
        "spark.jars.packages": os.getenv(
            "SPARK_JDBC_PACKAGE", "org.postgresql:postgresql:42.7.7"
        ),
    }


def create_spark_session(app_name: str = "dataops-medallion"):
    """Create or reuse a configured SparkSession; PySpark is optional for other modules."""
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError(
            "PySpark is not installed. Install requirements-spark.txt and configure Java 17 or 21."
        ) from exc

    builder = SparkSession.builder
    for key, value in spark_settings(app_name).items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return session
