"""Silver-to-Gold aggregation, Parquet snapshot, and warehouse publication."""

import logging
from collections import defaultdict
from typing import Any
from uuid import UUID

from sqlalchemy import Engine

from ingestion.config.source_config import DATASETS
from processing.python.common.transformation_tracker import TransformationTracker
from processing.python.gold.analytics import TABLE_ORDER, build_gold
from processing.python.gold.warehouse import WarehousePublisher
from storage.object_store import ParquetObjectStore

logger = logging.getLogger(__name__)
SOURCE_TO_GOLD = {
    "customers": ("dim_customers", "mart_customer_purchasing"),
    "products": ("dim_products", "mart_product_performance"),
    "orders": ("fact_orders", "mart_daily_sales", "mart_monthly_revenue", "mart_customer_purchasing"),
    "order_items": ("fact_orders", "mart_daily_sales", "mart_product_performance"),
    "payments": ("fact_payments", "mart_payment_status"),
    "inventory": ("fact_inventory", "mart_inventory_summary"),
    "shipments": ("fact_shipments",),
    "returns": ("fact_returns", "mart_return_analysis"),
}


class GoldPipeline:
    """Build a reproducible full Gold snapshot from Silver Parquet datasets."""

    def __init__(
        self,
        store: ParquetObjectStore,
        engine: Engine,
        tracker: Any | None = None,
        publisher: WarehousePublisher | None = None,
    ) -> None:
        self.store = store
        self.engine = engine
        self.tracker = tracker or TransformationTracker(engine)
        self.publisher = publisher or WarehousePublisher(engine)

    def run(self) -> dict[str, int]:
        silver: dict[str, list[dict[str, Any]]] = {}
        batch_records: dict[str, dict[UUID, int]] = defaultdict(dict)
        total_read = 0
        for dataset in DATASETS:
            rows: list[dict[str, Any]] = []
            for path in self.store.list_parquet("silver", dataset):
                envelopes = self.store.read_records(path)
                rows.extend(envelope.get("_raw", envelope) for envelope in envelopes)
                for envelope in envelopes:
                    batch_value = envelope.get("_metadata", {}).get("batch_id")
                    if batch_value:
                        batch_id = UUID(str(batch_value))
                        batch_records[dataset][batch_id] = batch_records[dataset].get(batch_id, 0) + 1
            silver[dataset] = rows
            total_read += len(rows)

        if total_read == 0:
            raise RuntimeError("No Silver records are available; refusing to publish an empty Gold snapshot.")
        model = build_gold(silver)
        counts: dict[str, int] = {}
        output_paths: dict[str, str] = {}
        runs: list[tuple[UUID, str, UUID | None, int]] = []
        for dataset, batches in batch_records.items():
            for batch_id, record_count in batches.items():
                run_id = self.tracker.start(dataset, batch_id, "silver", "gold", "silver_to_gold")
                runs.append((run_id, dataset, batch_id, record_count))
        try:
            counts = self.publisher.publish(model)
            for table in TABLE_ORDER:
                self.store.delete_layer("gold", table)
                path = self.store.write_records(
                    "gold",
                    table,
                    "2000-01-01",
                    "current",
                    model[table],
                )
                if path:
                    output_paths[table] = path
            for run_id, dataset, batch_id, record_count in runs:
                output_tables = SOURCE_TO_GOLD[dataset]
                output_path = ",".join(
                    output_paths[table] for table in output_tables if table in output_paths
                )
                written = sum(counts[table] for table in output_tables)
                self.tracker.finish(
                    run_id, dataset, batch_id, "gold", "succeeded", record_count, written, 0, output_path
                )
        except Exception as exc:
            for run_id, dataset, batch_id, record_count in runs:
                self.tracker.finish(
                    run_id, dataset, batch_id, "gold", "failed", record_count, 0, 0, None, str(exc)
                )
            logger.exception("Gold snapshot build failed")
            raise
        return {"silver_records_read": total_read, **counts}
