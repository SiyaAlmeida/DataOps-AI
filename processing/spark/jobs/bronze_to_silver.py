"""Incremental, batch-scoped Bronze-to-Silver PySpark transformation."""

import argparse
import logging
import os
from collections import defaultdict
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any
from uuid import UUID

from backend.app.database import engine as target_engine
from ingestion.config.source_config import DATASETS, get_dataset
from processing.spark.config.spark_config import create_spark_session
from processing.spark.jobs.silver_transformations import (
    AMOUNT_FIELDS,
    FOREIGN_KEYS,
    NONNEGATIVE_QUANTITY_FIELDS,
    STATUSES,
    expected_columns,
)
from processing.spark.utils.spark_helpers import (
    local_parquet_paths,
    postgres_jdbc_settings,
    spark_field_type,
    write_spark_parquet,
)
from storage.object_store import ParquetObjectStore

logger = logging.getLogger(__name__)
ORDERED_DATASETS = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "inventory",
    "shipments",
    "returns",
)


def _batch_and_date(path: str) -> tuple[str, str]:
    parts = PurePosixPath(path).parts
    batch = next(
        (part.split("=", 1)[1] for part in parts if part.startswith("batch_id=")), None
    )
    date_text = next(
        (part.split("=", 1)[1] for part in parts if part.startswith("ingestion_date=")),
        None,
    )
    if not batch or not date_text:
        raise ValueError(f"Bronze object path is missing batch/date partitions: {path}")
    UUID(batch)
    datetime.strptime(date_text, "%Y-%m-%d")
    return batch, date_text


def _reference_frame(spark: Any, store: ParquetObjectStore, dataset: str, column: str):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    paths = store.list_parquet("silver", dataset)
    if not paths:
        return spark.createDataFrame(
            [], StructType([StructField("__reference", StringType(), True)])
        )
    with local_parquet_paths(store, paths) as local_paths:
        source = spark.read.parquet(*local_paths)
        references = (
            source.select(
                F.get_json_object("record_json", f"$._raw.{column}").alias(
                    "__reference"
                )
            )
            .where(F.col("__reference").isNotNull())
            .distinct()
            .persist()
        )
        references.count()
        return references


def transform_batch(spark: Any, source: Any, spec: Any, references: dict[str, Any]):
    """Return clean envelopes and explicitly rejected envelopes for one Bronze batch."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import MapType, StringType

    data = source.withColumn("__raw_json", F.get_json_object("record_json", "$._raw"))
    data = data.withColumn(
        "__raw",
        F.from_json(F.col("__raw_json"), MapType(StringType(), StringType(), True)),
    )
    data = data.withColumn(
        "__metadata",
        F.from_json(
            F.get_json_object("record_json", "$._metadata"),
            MapType(StringType(), StringType(), True),
        ),
    )
    data = data.withColumn(
        "__normalized",
        F.transform_keys(
            F.col("__raw"),
            lambda key, _value: F.lower(
                F.regexp_replace(F.trim(key), r"[^A-Za-z0-9]+", "_")
            ),
        ),
    )

    expected = expected_columns(spec)
    reasons = []
    unknown_columns = F.array_except(
        F.map_keys(F.col("__normalized")), F.array(*[F.lit(c) for c in expected])
    )
    reasons.append(
        F.when(
            F.size(unknown_columns) > 0,
            F.concat(F.lit("Unexpected columns: "), F.concat_ws(",", unknown_columns)),
        )
    )
    for field in sorted(spec.required):
        reasons.append(
            F.when(
                F.element_at("__normalized", field).isNull()
                | (F.trim(F.element_at("__normalized", field)) == ""),
                F.lit(f"Missing required field: {field}"),
            )
        )

    casts = {}
    for field, field_type in spec.fields.items():
        raw_value = F.element_at("__normalized", field)
        if field_type == "datetime":
            cast_value = F.to_timestamp(raw_value)
        elif field_type is int:
            cast_value = raw_value.cast("integer")
        elif field_type is bool:
            cast_value = raw_value.cast("boolean")
        elif field_type.__name__ == "Decimal":
            cast_value = raw_value.cast("decimal(12,2)")
        else:
            cast_value = raw_value.cast("string")
            if field in {"status", "method", "category", "warehouse_code"}:
                cast_value = F.lower(F.regexp_replace(F.trim(cast_value), r"\s+", "_"))
            elif field == "email":
                cast_value = F.lower(F.trim(cast_value))
        casts[field] = cast_value
        reasons.append(
            F.when(
                raw_value.isNotNull() & (F.trim(raw_value) != "") & cast_value.isNull(),
                F.lit(f"Invalid data type for {field}"),
            )
        )

    data = data.select(
        "*", *[expression.alias(field) for field, expression in casts.items()]
    )

    for field in AMOUNT_FIELDS.intersection(spec.fields):
        reasons.append(
            F.when(
                F.col(field) < 0, F.lit(f"Negative amount is not allowed in {field}")
            )
        )
    for field in NONNEGATIVE_QUANTITY_FIELDS.intersection(spec.fields):
        reasons.append(
            F.when(
                F.col(field) < 0, F.lit(f"Negative quantity is not allowed in {field}")
            )
        )
    if "quantity" in spec.fields:
        reasons.append(
            F.when(F.col("quantity") <= 0, F.lit("Quantity must be positive."))
        )
    if {"quantity_on_hand", "quantity_reserved"}.issubset(spec.fields):
        reasons.append(
            F.when(
                F.col("quantity_reserved") > F.col("quantity_on_hand"),
                F.lit("Reserved inventory exceeds quantity on hand."),
            )
        )
    if "email" in spec.fields:
        reasons.append(
            F.when(
                ~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"),
                F.lit("Invalid email address."),
            )
        )
    allowed_statuses = STATUSES.get(spec.name)
    if allowed_statuses:
        reasons.append(
            F.when(
                ~F.col("status").isin(*allowed_statuses),
                F.lit(f"Invalid {spec.name} status."),
            )
        )
    data = data.withColumn("__reason", F.concat_ws("; ", *reasons))

    for field, (target_dataset, target_field) in FOREIGN_KEYS.get(
        spec.name, {}
    ).items():
        refs = references.get(target_dataset)
        if refs is None:
            refs = _reference_frame(
                spark,
                store=references["__store"],
                dataset=target_dataset,
                column=target_field,
            )
            references[target_dataset] = refs
        aliased = refs.withColumnRenamed("__reference", f"__ref_{field}")
        data = data.join(
            aliased, F.col(field).cast("string") == F.col(f"__ref_{field}"), "left"
        )
        data = data.withColumn(
            "__reason",
            F.concat_ws(
                "; ",
                F.col("__reason"),
                F.when(
                    F.col(field).isNotNull() & F.col(f"__ref_{field}").isNull(),
                    F.lit(f"Foreign key {field} references missing {target_dataset}."),
                ),
            ),
        ).drop(f"__ref_{field}")

    source_rejection = F.element_at("__metadata", "source_rejection_reason")
    data = data.withColumn(
        "__reason", F.concat_ws("; ", F.col("__reason"), source_rejection)
    )
    data = data.withColumn(
        "__reason",
        F.when(F.col("__reason") == "", F.lit(None)).otherwise(F.col("__reason")),
    )

    invalid = data.where(F.col("__reason").isNotNull())
    valid = data.where(F.col("__reason").isNull())
    primary_key = list(spec.primary_key)
    watermark = spec.watermark_column
    ordering = (
        [F.col(watermark).desc_nulls_last()]
        if watermark and watermark in spec.fields
        else []
    )
    ordering.append(F.col("record_json").desc())
    dedup_window = Window.partitionBy(*primary_key).orderBy(*ordering)
    valid = valid.withColumn("__row_number", F.row_number().over(dedup_window))
    duplicates = valid.where(F.col("__row_number") > 1).withColumn(
        "__reason", F.lit("Duplicate primary key; retained the latest record.")
    )
    valid = valid.where(F.col("__row_number") == 1)

    empty_map = F.from_json(F.lit("{}"), MapType(StringType(), StringType(), True))
    metadata = F.map_concat(
        F.coalesce(F.col("__metadata"), empty_map),
        F.create_map(F.lit("spark_transformed"), F.lit("true")),
    )
    clean_json = F.to_json(
        F.struct(
            F.struct(*[F.col(field).alias(field) for field in expected]).alias("_raw"),
            metadata.alias("_metadata"),
        ),
        options={"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"},
    ).alias("record_json")
    clean = valid.select(*[F.col(field) for field in expected], clean_json)

    rejected = invalid.unionByName(duplicates, allowMissingColumns=True)
    rejected_meta = F.map_concat(
        F.coalesce(F.col("__metadata"), empty_map),
        F.create_map(
            F.lit("rejection_reason"),
            F.col("__reason"),
            F.lit("spark_transformed"),
            F.lit("true"),
        ),
    )
    rejected_json = F.to_json(
        F.struct(
            F.col("__raw").alias("_raw"),
            rejected_meta.alias("_metadata"),
        )
    ).alias("record_json")
    rejected = rejected.select(rejected_json)
    return clean, rejected


def _latest_snapshot(typed: Any, spec: Any):
    """Keep the latest Silver version of each key for the dbt-facing current snapshot."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    ordering = []
    if spec.watermark_column and spec.watermark_column in spec.fields:
        ordering.append(F.col(spec.watermark_column).desc_nulls_last())
    ordering.append(F.col("record_json").desc())
    return (
        typed.withColumn(
            "__snapshot_rank",
            F.row_number().over(
                Window.partitionBy(*spec.primary_key).orderBy(*ordering)
            ),
        )
        .where(F.col("__snapshot_rank") == 1)
        .drop("__snapshot_rank", "record_json")
    )


def run(
    dataset: str | None = None,
    full: bool = False,
    spark: Any | None = None,
    store: ParquetObjectStore | None = None,
    engine: Any | None = None,
) -> dict[str, int]:
    """Process pending Bronze batches in dependency order and persist lineage."""
    owned_spark = spark is None
    spark = spark or create_spark_session("dataops-bronze-to-silver")
    store = store or ParquetObjectStore()
    engine = engine or target_engine
    tracker_totals = {"read": 0, "written": 0, "rejected": 0, "batches": 0}
    references: dict[str, Any] = {"__store": store}
    selected = (dataset,) if dataset else ORDERED_DATASETS
    try:
        from processing.python.common.transformation_tracker import (
            TransformationTracker,
        )

        lineage = TransformationTracker(engine)
        for name in selected:
            spec = get_dataset(name)
            batch_paths: dict[str, list[str]] = defaultdict(list)
            for path in store.list_parquet("bronze", name):
                batch_id, _ = _batch_and_date(path)
                batch_paths[batch_id].append(path)
            for batch_id_text, paths in sorted(batch_paths.items()):
                batch_id = UUID(batch_id_text)
                if not full and lineage.is_processed(batch_id, name, "silver"):
                    continue
                ingestion_date = _batch_and_date(paths[0])[1]
                run_id = lineage.start(
                    name, batch_id, "bronze", "silver", "spark_bronze_to_silver"
                )
                records_read = records_written = records_rejected = 0
                output_paths: list[str] = []
                try:
                    with local_parquet_paths(store, paths) as local_paths:
                        source = spark.read.parquet(*local_paths)
                        records_read = source.count()
                        clean, rejected = transform_batch(
                            spark, source, spec, references
                        )
                        clean = clean.persist()
                        rejected = rejected.persist()
                        records_written = clean.count()
                        records_rejected = rejected.count()
                        store.delete_batch(
                            "silver", name, ingestion_date, batch_id_text
                        )
                        store.delete_batch(
                            "silver", f"rejected_{name}", ingestion_date, batch_id_text
                        )
                        output_paths.extend(
                            write_spark_parquet(
                                store,
                                clean,
                                "silver",
                                name,
                                ingestion_date,
                                batch_id_text,
                            )
                        )
                        if records_rejected:
                            output_paths.extend(
                                write_spark_parquet(
                                    store,
                                    rejected,
                                    "silver",
                                    f"rejected_{name}",
                                    ingestion_date,
                                    batch_id_text,
                                )
                            )
                        clean.unpersist()
                        rejected.unpersist()
                    prior_references = references.get(name)
                    if prior_references is not None and hasattr(
                        prior_references, "unpersist"
                    ):
                        prior_references.unpersist()
                    references[name] = _reference_frame(
                        spark, store, name, spec.primary_key[0]
                    )
                    status = "partial" if records_rejected else "succeeded"
                    lineage.finish(
                        run_id,
                        name,
                        batch_id,
                        "silver",
                        status,
                        records_read,
                        records_written,
                        records_rejected,
                        output_paths,
                    )
                    tracker_totals["read"] += records_read
                    tracker_totals["written"] += records_written
                    tracker_totals["rejected"] += records_rejected
                    tracker_totals["batches"] += 1
                except Exception as exc:
                    if "clean" in locals() and hasattr(clean, "unpersist"):
                        clean.unpersist()
                    if "rejected" in locals() and hasattr(rejected, "unpersist"):
                        rejected.unpersist()
                    lineage.finish(
                        run_id,
                        name,
                        batch_id,
                        "silver",
                        "failed",
                        records_read,
                        records_written,
                        records_rejected,
                        output_paths,
                        str(exc),
                    )
                    logger.exception(
                        "Spark Silver transformation failed for %s batch %s",
                        name,
                        batch_id,
                    )
                    raise
            _publish_postgres_snapshot(spark, store, spec)
        return tracker_totals
    finally:
        if owned_spark:
            spark.stop()


def _publish_postgres_snapshot(spark: Any, store: ParquetObjectStore, spec: Any) -> int:
    """Publish the complete current Silver dataset to a dedicated dbt-readable schema."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructField, StructType

    paths = store.list_parquet("silver", spec.name)
    if not paths:
        raise RuntimeError(
            f"No Silver Parquet objects exist for dataset {spec.name!r}."
        )
    schema = StructType(
        [
            StructField(field, spark_field_type(field_type), True)
            for field, field_type in spec.fields.items()
        ]
    )
    with local_parquet_paths(store, paths) as local_paths:
        envelopes = spark.read.parquet(*local_paths)
        typed = _latest_snapshot(
            envelopes.select(
                F.col("record_json"),
                F.from_json(F.get_json_object("record_json", "$._raw"), schema).alias(
                    "__raw"
                ),
            ).select("record_json", "__raw.*"),
            spec,
        )
        row_count = typed.count()
        jdbc_url, properties = postgres_jdbc_settings()
        typed.coalesce(int(os.getenv("SPARK_JDBC_PARTITIONS", "2"))).write.format(
            "jdbc"
        ).options(
            **properties,
            url=jdbc_url,
            dbtable=f"spark_silver.{spec.table}",
            batchsize=os.getenv("SPARK_JDBC_BATCH_SIZE", "1000"),
            truncate="true",
        ).mode("overwrite").save()
    logger.info(
        "Published %s Silver rows to spark_silver.%s via JDBC",
        row_count,
        spec.table,
    )
    return row_count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=tuple(DATASETS))
    parser.add_argument("--full", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=os.getenv("SPARK_LOG_LEVEL", "INFO"))
    print(run(dataset=args.dataset, full=args.full))


if __name__ == "__main__":
    main()
