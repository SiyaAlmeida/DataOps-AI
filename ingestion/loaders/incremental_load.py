"""Incremental-load facade over the common ingestion runner."""

from typing import Any

from sqlalchemy import Engine

from ingestion.config.source_config import DatasetSpec
from ingestion.loaders.base_loader import IngestionRunner
from ingestion.sources.base_connector import RecordSource


class IncrementalLoad:
    """Execute a composite-watermark extraction with retry-safe overlap support."""

    def __init__(self, engine: Engine) -> None:
        self.runner = IngestionRunner(engine)

    def run(
        self,
        source: RecordSource,
        source_type: str,
        spec: DatasetSpec,
        lookback_seconds: int = 0,
        **context: Any,
    ) -> dict[str, Any]:
        return self.runner.run(
            source,
            source_type,
            spec,
            mode="incremental",
            lookback_seconds=lookback_seconds,
            **context,
        )
