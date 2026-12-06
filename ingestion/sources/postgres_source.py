"""Read-only PostgreSQL table/query connector with parameterized watermarks."""

import re
from collections.abc import Iterator, Mapping
from typing import Any
from uuid import UUID

from sqlalchemy import Engine, text

from ingestion.sources.base_connector import SourceRecord

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class PostgresSource:
    """Extract rows from a configured PostgreSQL schema/table."""

    def __init__(
        self,
        engine: Engine,
        schema: str,
        table: str,
        primary_key: str = "id",
        watermark_column: str | None = None,
        watermark_type: Any = "datetime",
        primary_key_type: Any = UUID,
        batch_size: int = 1000,
    ) -> None:
        self.engine = engine
        self.schema = self._identifier(schema)
        self.table = self._identifier(table)
        self.primary_key = self._identifier(primary_key)
        self.watermark_column = self._identifier(watermark_column) if watermark_column else None
        self.watermark_type = watermark_type
        self.primary_key_type = primary_key_type
        self.batch_size = batch_size
        if batch_size < 1:
            raise ValueError("batch_size must be greater than zero.")

    @staticmethod
    def _identifier(value: str) -> str:
        if not IDENTIFIER.fullmatch(value):
            raise ValueError(f"Unsafe PostgreSQL identifier: {value!r}")
        return value

    def records(self, watermark: Mapping[str, Any] | None = None) -> Iterator[SourceRecord]:
        table_name = f'"{self.schema}"."{self.table}"'
        query = f"SELECT * FROM {table_name}"
        params: dict[str, Any] = {}
        if watermark and self.watermark_column:
            value_cast = self._cast_for(self.watermark_type)
            if watermark.get("inclusive"):
                query += f' WHERE "{self.watermark_column}" >= CAST(:wm_value AS {value_cast})'
                params = {"wm_value": watermark["value"]}
            else:
                key_cast = self._cast_for(self.primary_key_type)
                query += (
                    f' WHERE ("{self.watermark_column}" > CAST(:wm_value AS {value_cast})'
                    f' OR ("{self.watermark_column}" = CAST(:wm_value AS {value_cast}) '
                    f'AND "{self.primary_key}" > CAST(:wm_key AS {key_cast})))'
                )
                params = {"wm_value": watermark["value"], "wm_key": watermark["key"]}
        query += f' ORDER BY "{self.watermark_column or self.primary_key}", "{self.primary_key}"'
        with self.engine.connect() as connection:
            result = connection.execution_options(stream_results=True).execute(text(query), params)
            while rows := result.fetchmany(self.batch_size):
                for row in rows:
                    data = dict(row._mapping)
                    yield SourceRecord(data, str(data.get(self.primary_key, "")))

    def rejected(self) -> Iterator[Any]:
        return iter(())

    @staticmethod
    def _cast_for(value_type: Any) -> str:
        if value_type == "datetime":
            return "timestamptz"
        if value_type is UUID:
            return "uuid"
        if value_type is int:
            return "bigint"
        if value_type is str:
            return "text"
        raise ValueError(f"Unsupported PostgreSQL watermark type: {value_type!r}")
