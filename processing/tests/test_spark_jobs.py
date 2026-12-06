"""Small Spark transformation and Parquet contract tests."""

import importlib.util
import json
import os
import shutil
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest

from ingestion.config.source_config import get_dataset
from processing.spark.config.spark_config import spark_settings
from processing.spark.jobs.bronze_to_silver import _latest_snapshot, transform_batch
from processing.spark.utils.spark_helpers import write_spark_parquet
from storage.object_store import ParquetObjectStore

JAVA_HOME = os.getenv("JAVA_HOME")
HAS_JAVA = shutil.which("java") is not None or bool(
    JAVA_HOME
    and (
        Path(JAVA_HOME) / "bin" / ("java.exe" if os.name == "nt" else "java")
    ).is_file()
)
HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None
HAS_WINDOWS_HADOOP = os.name != "nt" or bool(
    os.getenv("HADOOP_HOME")
    and (Path(os.environ["HADOOP_HOME"]) / "bin" / "winutils.exe").is_file()
)


def test_spark_settings_are_bounded_for_local_development(monkeypatch) -> None:
    monkeypatch.setenv("SPARK_MASTER", "local[1]")
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "2")

    settings = spark_settings("unit-test")

    assert settings["spark.master"] == "local[1]"
    assert settings["spark.sql.shuffle.partitions"] == "2"
    assert settings["spark.driver.memory"] == "2g"


@pytest.mark.skipif(
    not HAS_JAVA or not HAS_PYSPARK or not HAS_WINDOWS_HADOOP,
    reason="Spark integration requires Java 17/21, PySpark, and winutils.exe on native Windows.",
)
def test_spark_cleans_duplicates_and_round_trips_parquet(
    tmp_path: Path, monkeypatch
) -> None:
    from processing.spark.config.spark_config import create_spark_session

    monkeypatch.setenv("SPARK_MASTER", "local[1]")
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "1g")
    spark = create_spark_session("dataops-spark-test")
    store = ParquetObjectStore(backend="local", local_root=tmp_path)
    batch_id = str(uuid4())
    now = datetime.now(UTC).isoformat()
    valid_id = str(uuid4())
    valid = {
        "id": valid_id,
        "full_name": "Ada Lovelace",
        "email": "ADA@EXAMPLE.COM",
        "phone": None,
        "created_at": now,
        "updated_at": now,
    }
    duplicate = {**valid}
    invalid = {**valid, "id": str(uuid4()), "email": "not-an-email"}
    rows = [
        {
            "record_json": json.dumps(
                {
                    "_raw": record,
                    "_metadata": {
                        "batch_id": batch_id,
                        "source_locator": f"test:{index}",
                    },
                }
            )
        }
        for index, record in enumerate((valid, duplicate, invalid), start=1)
    ]
    try:
        clean, rejected = transform_batch(
            spark,
            spark.createDataFrame(rows),
            get_dataset("customers"),
            {"__store": store},
        )
        assert clean.count() == 1
        assert rejected.count() == 2
        paths = write_spark_parquet(
            store, clean, "silver", "customers", "2026-12-02", batch_id
        )
        assert paths
        decoded = store.read_records(paths[0])
        assert decoded[0]["_raw"]["email"] == "ada@example.com"
        assert decoded[0]["_metadata"]["batch_id"] == batch_id

        older = datetime.now(UTC)
        latest = spark.createDataFrame(
            [
                (valid_id, older, '{"version":"a"}', "older@example.com"),
                (valid_id, older, '{"version":"z"}', "latest@example.com"),
            ],
            "id string, updated_at timestamp, record_json string, email string",
        )
        snapshot = _latest_snapshot(latest, get_dataset("customers"))
        assert snapshot.count() == 1
        assert snapshot.first()["email"] == "latest@example.com"
    finally:
        spark.stop()
