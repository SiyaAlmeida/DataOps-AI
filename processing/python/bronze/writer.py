"""Batch-scoped raw record writer for immutable Bronze Parquet objects."""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from ingestion.sources.base_connector import SourceRecord, SourceRejection
from storage.object_store import ParquetObjectStore


class BronzeBatchWriter:
    """Buffer raw extraction rows and write immutable, batch-partitioned Parquet."""

    def __init__(
        self,
        store: ParquetObjectStore,
        dataset: str,
        source_type: str,
        batch_id: UUID,
        ingestion_date: str | None = None,
        batch_size: int = 1000,
        ingested_at: datetime | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("Bronze batch_size must be greater than zero.")
        self.store = store
        self.dataset = dataset
        self.source_type = source_type
        self.batch_id = batch_id
        self.ingestion_date = ingestion_date or datetime.now(UTC).date().isoformat()
        self.ingested_at = ingested_at or datetime.now(UTC)
        self.batch_size = batch_size
        self.part = 0
        self._buffer: list[dict[str, Any]] = []
        self.paths: list[str] = []

    def write(self, source_record: SourceRecord | SourceRejection) -> None:
        self._buffer.append(
            {
                "_raw": dict(source_record.data) if isinstance(source_record, SourceRecord) else dict(source_record.payload),
                "_metadata": {
                    "dataset": self.dataset,
                    "source_type": self.source_type,
                    "source_locator": source_record.locator,
                    "ingested_at": self.ingested_at.isoformat(),
                    "batch_id": str(self.batch_id),
                    "source_rejection_reason": (
                        source_record.reason if isinstance(source_record, SourceRejection) else None
                    ),
                },
            }
        )
        if len(self._buffer) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self._buffer:
            return
        path = self.store.write_records(
            "bronze",
            self.dataset,
            self.ingestion_date,
            self.batch_id,
            self._buffer,
            immutable=True,
            part=self.part,
        )
        if path is not None:
            self.paths.append(path)
            self.part += 1
        self._buffer.clear()
