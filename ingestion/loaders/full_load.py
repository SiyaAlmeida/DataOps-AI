"""Full-load facade over the common ingestion runner."""

from typing import Any

from sqlalchemy import Engine

from ingestion.config.source_config import DatasetSpec
from ingestion.loaders.base_loader import IngestionRunner
from ingestion.sources.base_connector import RecordSource


class FullLoad:
    """Execute a complete source extraction with idempotent target upserts."""

    def __init__(self, engine: Engine) -> None:
        self.runner = IngestionRunner(engine)

    def run(self, source: RecordSource, source_type: str, spec: DatasetSpec, **context: Any) -> dict[str, Any]:
        return self.runner.run(source, source_type, spec, mode="full", **context)
