"""Persist immutable raw CDC envelopes into partitioned Bronze Parquet."""

from datetime import UTC, datetime
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from storage.object_store import ParquetObjectStore


class CdcBronzeWriter:
    def __init__(self, store: ParquetObjectStore | None = None) -> None:
        self.store = store or ParquetObjectStore()

    def write_event(self, event: dict[str, Any]) -> str:
        event_timestamp = event.get("event_timestamp")
        try:
            event_date = (
                datetime.fromisoformat(event_timestamp).date()
                if event_timestamp
                else datetime.now(UTC).date()
            )
        except ValueError:
            event_date = datetime.now(UTC).date()
        dataset = f"cdc_{event['dataset']}"
        record = {
            "_cdc": {
                key: event.get(key)
                for key in (
                    "event_id",
                    "dataset",
                    "operation",
                    "source",
                    "primary_key",
                    "event_timestamp",
                    "source_timestamp_ms",
                    "topic",
                    "partition",
                    "offset",
                )
            },
            "_before": event.get("before"),
            "_after": event.get("after"),
            "_raw_event": event.get("raw_event"),
            "_raw_key": event.get("raw_key"),
            "_error": event.get("error_detail"),
        }
        path = self.store.write_records(
            "bronze",
            dataset,
            event_date,
            uuid5(NAMESPACE_URL, f"dataops-cdc:{event['event_id']}"),
            [record],
            immutable=True,
        )
        if not path:
            raise RuntimeError("The CDC Bronze writer did not return an object path.")
        return path
