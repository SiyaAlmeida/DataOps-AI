"""Persistence for composite dataset watermarks in dataops.ingestion_watermarks."""

import json
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Engine, text


class WatermarkRepository:
    """Load/store a JSON cursor in the existing watermark_value text column."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def get(self, dataset_id: UUID, key: str) -> dict[str, Any] | None:
        with self.engine.connect() as connection:
            value = connection.execute(
                text(
                    "SELECT watermark_value FROM dataops.ingestion_watermarks "
                    "WHERE dataset_id = :dataset_id AND watermark_key = :key"
                ),
                {"dataset_id": dataset_id, "key": key},
            ).scalar_one_or_none()
        return json.loads(value) if value else None

    @staticmethod
    def serialize(cursor: dict[str, Any] | None) -> str | None:
        if cursor is None:
            return None
        return json.dumps(
            {name: value.isoformat() if hasattr(value, "isoformat") else str(value) for name, value in cursor.items()},
            separators=(",", ":"),
            sort_keys=True,
        )

    def set_in_transaction(
        self,
        connection: Any,
        dataset_id: UUID,
        key: str,
        cursor: dict[str, Any],
    ) -> None:
        connection.execute(
            text(
                "INSERT INTO dataops.ingestion_watermarks "
                "(id, dataset_id, watermark_key, watermark_value, created_at, updated_at) "
                "VALUES (:id, :dataset_id, :key, :value, now(), now()) "
                "ON CONFLICT (dataset_id, watermark_key) DO UPDATE SET "
                "watermark_value = EXCLUDED.watermark_value, updated_at = now()"
            ),
            {
                "id": uuid4(),
                "dataset_id": dataset_id,
                "key": key,
                "value": self.serialize(cursor),
            },
        )
