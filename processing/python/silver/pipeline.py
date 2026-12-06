"""Incremental Bronze-to-Silver orchestration."""

import logging
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Engine

from ingestion.config.source_config import DATASETS, get_dataset
from processing.python.common.transformation_tracker import TransformationTracker
from processing.python.silver.transform import transform_batch
from storage.object_store import ParquetObjectStore

logger = logging.getLogger(__name__)
ORDERED_DATASETS = ("customers", "products", "orders", "order_items", "payments", "inventory", "shipments", "returns")


class SilverPipeline:
    """Clean every not-yet-processed Bronze batch into versioned Silver files."""

    def __init__(self, store: ParquetObjectStore, engine: Engine, tracker: Any | None = None) -> None:
        self.store = store
        self.engine = engine
        self.tracker = tracker or TransformationTracker(engine)

    def run(self, dataset: str | None = None, full: bool = False) -> dict[str, int]:
        selected = (dataset,) if dataset else ORDERED_DATASETS
        references = self._reference_keys()
        totals = {"read": 0, "written": 0, "rejected": 0, "batches": 0}
        for name in selected:
            spec = get_dataset(name)
            for path in self.store.list_parquet("bronze", name):
                records = self.store.read_records(path)
                batch_id = self._batch_id(path, records)
                if batch_id and not full and self.tracker.is_processed(batch_id, name, "silver"):
                    continue
                totals["batches"] += 1
                totals["read"] += len(records)
                run_id = self.tracker.start(name, batch_id, "bronze", "silver", "bronze_to_silver")
                try:
                    clean, rejected = transform_batch(records, spec, references)
                    date_text = self._partition_date(path)
                    output_paths = []
                    output_path = self.store.write_records(
                        "silver", name, date_text, batch_id or "unknown", self._envelopes(clean, records, batch_id),
                    )
                    if output_path:
                        output_paths.append(output_path)
                    if rejected:
                        rejected_path = self.store.write_records(
                            "silver",
                            f"rejected_{name}",
                            date_text,
                            batch_id or "unknown",
                            rejected,
                        )
                        if rejected_path:
                            output_paths.append(rejected_path)
                    references[name] = references.get(name, set()) | {
                        str(row[spec.primary_key[0]]) for row in clean
                    }
                    self.tracker.finish(
                        run_id, name, batch_id, "silver", "partial" if rejected else "succeeded",
                        len(records), len(clean), len(rejected), ",".join(output_paths),
                    )
                    totals["written"] += len(clean)
                    totals["rejected"] += len(rejected)
                except Exception as exc:
                    self.tracker.finish(
                        run_id, name, batch_id, "silver", "failed", len(records), 0, 0, None, str(exc)
                    )
                    logger.exception("Silver transformation failed for %s batch %s", name, batch_id)
                    raise
        return totals

    def _reference_keys(self) -> dict[str, set[str]]:
        references: dict[str, set[str]] = defaultdict(set)
        for name, spec in DATASETS.items():
            for path in self.store.list_parquet("silver", name):
                for envelope in self.store.read_records(path):
                    record = envelope.get("_raw", envelope)
                    if spec.primary_key[0] in record:
                        references[name].add(str(record[spec.primary_key[0]]))
        return references

    @staticmethod
    def _batch_id(path: str, records: list[dict[str, Any]]) -> UUID | None:
        for record in records:
            value = record.get("_metadata", {}).get("batch_id")
            if value:
                return UUID(str(value))
        for segment in path.split("/"):
            if segment.startswith("batch_id="):
                try:
                    return UUID(segment.split("=", 1)[1])
                except ValueError:
                    return None
        return None

    @staticmethod
    def _partition_date(path: str) -> str:
        for segment in path.split("/"):
            if segment.startswith("ingestion_date="):
                return segment.split("=", 1)[1]
        raise ValueError(f"Bronze object has no ingestion_date partition: {path}")

    @staticmethod
    def _envelopes(
        clean: list[dict[str, Any]],
        source_records: list[dict[str, Any]],
        batch_id: UUID | None,
    ) -> list[dict[str, Any]]:
        by_key = {}
        for source in source_records:
            raw = source.get("_raw", source)
            if "id" in raw:
                by_key[str(raw["id"])] = source.get("_metadata", {})
        return [
            {
                "_raw": record,
                "_metadata": {
                    **by_key.get(str(record.get("id")), {}),
                    "batch_id": str(batch_id) if batch_id else None,
                    "silver_transformed_at": datetime.now(UTC).isoformat(),
                },
            }
            for record in clean
        ]
