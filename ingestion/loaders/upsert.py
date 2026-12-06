"""Idempotent target upserts for configured e-commerce datasets."""

import re
from collections.abc import Mapping
from typing import Any

from sqlalchemy import Engine, text

from ingestion.config.source_config import DatasetSpec

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Unsafe target identifier: {value!r}")
    return f'"{value}"'


def upsert_record(engine: Engine, spec: DatasetSpec, record: Mapping[str, Any]) -> str:
    """Insert or update a row; return inserted, updated, or skipped."""
    columns = tuple(record)
    if not columns or not set(columns).issubset(spec.fields):
        raise ValueError(f"Record columns do not match configured dataset {spec.name!r}.")
    keys = spec.primary_key
    missing_keys = set(keys).difference(record)
    if missing_keys:
        raise ValueError(f"Missing conflict key(s): {', '.join(sorted(missing_keys))}.")
    quoted_table = f"{_identifier(spec.schema)}.{_identifier(spec.table)}"
    columns_sql = ", ".join(_identifier(column) for column in columns)
    values_sql = ", ".join(f":{column}" for column in columns)
    conflict_sql = ", ".join(_identifier(column) for column in keys)
    updates = [column for column in columns if column not in keys]
    if not updates:
        raise ValueError("Upsert row must include non-key data.")
    update_sql = ", ".join(
        f"{_identifier(column)} = EXCLUDED.{_identifier(column)}" for column in updates
    )
    distinct_sql = " OR ".join(
        f"{quoted_table}.{_identifier(column)} IS DISTINCT FROM EXCLUDED.{_identifier(column)}"
        for column in updates
    )
    statement = (
        f"INSERT INTO {quoted_table} ({columns_sql}) VALUES ({values_sql}) "
        f"ON CONFLICT ({conflict_sql}) DO UPDATE SET {update_sql} "
        f"WHERE {distinct_sql}"
    )
    with engine.begin() as connection:
        if engine.dialect.name == "postgresql":
            result = connection.execute(
                text(statement + " RETURNING (xmax = 0) AS was_inserted"),
                dict(record),
            )
            outcome = result.scalar_one_or_none()
            return "skipped" if outcome is None else "inserted" if outcome else "updated"

        where_sql = " AND ".join(f"{_identifier(column)} = :key_{index}" for index, column in enumerate(keys))
        existing = connection.execute(
            text(f"SELECT 1 FROM {quoted_table} WHERE {where_sql}"),
            {f"key_{index}": record[key] for index, key in enumerate(keys)},
        ).first()
        result = connection.execute(text(statement), dict(record))
        if result.rowcount == 0:
            return "skipped"
        return "updated" if existing else "inserted"
