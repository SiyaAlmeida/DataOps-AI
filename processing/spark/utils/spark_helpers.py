"""Shared Spark I/O, schema conversion, and metadata helpers."""

import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Any
from uuid import UUID

from sqlalchemy import Engine
from sqlalchemy.engine import make_url

from processing.python.common.transformation_tracker import TransformationTracker
from storage.object_store import ParquetObjectStore


@contextmanager
def local_parquet_paths(
    store: ParquetObjectStore,
    object_paths: list[str],
) -> Iterator[list[str]]:
    """Expose object-store Parquet parts to Spark without decoding rows in Python."""
    if store.backend == "local":
        paths = []
        for object_path in object_paths:
            path = store.local_root.joinpath(*PurePosixPath(object_path).parts)
            if not path.is_file():
                raise FileNotFoundError(f"Parquet object is missing: {object_path}")
            paths.append(str(path))
        yield paths
        return

    with tempfile.TemporaryDirectory(prefix="dataops-spark-input-") as directory:
        root = Path(directory)
        paths = []
        for index, object_path in enumerate(object_paths):
            local_path = root / f"{index:08d}-{PurePosixPath(object_path).name}"
            store.download_object(object_path, local_path)
            paths.append(str(local_path))
        yield paths


def write_spark_parquet(
    store: ParquetObjectStore,
    dataframe: Any,
    layer: str,
    dataset: str,
    ingestion_date: str,
    batch_id: str,
) -> list[str]:
    """Write Spark Parquet parts directly from disk into the configured object store."""
    with tempfile.TemporaryDirectory(prefix="dataops-spark-output-") as directory:
        output_dir = Path(directory) / "parquet"
        dataframe.select("record_json").write.mode("overwrite").option(
            "compression", "snappy"
        ).parquet(str(output_dir))
        part_files = sorted(output_dir.glob("part-*.parquet"))
        results = []
        for index, part_path in enumerate(part_files):
            object_path = store.write_parquet_file(
                layer, dataset, ingestion_date, batch_id, part_path, part=index
            )
            if object_path:
                results.append(object_path)
        return results


def spark_field_type(field_type: Any):
    from decimal import Decimal
    from uuid import UUID

    from pyspark.sql.types import (
        BooleanType,
        DecimalType,
        IntegerType,
        StringType,
        TimestampType,
    )

    if field_type is UUID or field_type is str:
        return StringType()
    if field_type is int:
        return IntegerType()
    if field_type is bool:
        return BooleanType()
    if field_type is Decimal:
        return DecimalType(12, 2)
    if field_type == "datetime":
        return TimestampType()
    raise TypeError(f"Unsupported Spark field type: {field_type!r}")


def postgres_jdbc_settings() -> tuple[str, dict[str, str]]:
    """Resolve PostgreSQL JDBC settings from the application's standard environment."""
    import os

    database_url = os.getenv("DATABASE_URL")
    if database_url:
        url = make_url(database_url)
        host, port, database = url.host, url.port or 5432, url.database
        username, password = url.username, url.password
    else:
        host = os.getenv("POSTGRES_HOST", "localhost")
        port = int(os.getenv("POSTGRES_PORT", "5432"))
        database = os.getenv("POSTGRES_DB", "dataops_ai")
        username = os.getenv("POSTGRES_USER", "dataops_user")
        password = os.getenv("POSTGRES_PASSWORD")
    if not host or not database or not username or not password:
        raise ValueError(
            "PostgreSQL host, database, user, and password are required for Spark JDBC writes."
        )
    return (
        f"jdbc:postgresql://{host}:{port}/{database}",
        {"user": username, "password": password, "driver": "org.postgresql.Driver"},
    )


def start_lineage(
    engine: Engine,
    dataset: str,
    batch_id: UUID,
    source_layer: str,
    target_layer: str,
    transformation: str,
) -> tuple[TransformationTracker, UUID]:
    tracker = TransformationTracker(engine)
    return tracker, tracker.start(
        dataset, batch_id, source_layer, target_layer, transformation
    )


def finish_lineage(
    tracker: TransformationTracker,
    run_id: UUID,
    dataset: str,
    batch_id: UUID,
    target_layer: str,
    status: str,
    records_read: int,
    records_written: int,
    records_rejected: int,
    output_paths: list[str],
    error: str | None = None,
) -> None:
    tracker.finish(
        run_id,
        dataset,
        batch_id,
        target_layer,
        status,
        records_read,
        records_written,
        records_rejected,
        ",".join(output_paths) if output_paths else None,
        error,
    )
