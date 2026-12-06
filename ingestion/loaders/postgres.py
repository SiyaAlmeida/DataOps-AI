"""Parameterized insert and upsert helpers for the source schema."""

from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import Engine, text

from ingestion.generators.ecommerce import SOURCE_TABLES


def insert_dataset(engine: Engine, dataset: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[str, int]:
    """Insert a generated dataset in FK-safe order in one transaction."""
    _validate_tables(dataset)
    counts: dict[str, int] = {}
    with engine.begin() as connection:
        for table in SOURCE_TABLES:
            rows = dataset.get(table, ())
            counts[table] = len(rows)
            if rows:
                _insert_rows(connection, table, rows, upsert=False)
    return counts


def upsert_dataset(engine: Engine, dataset: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[str, int]:
    """Insert or update rows by their primary key, preserving input parameterization."""
    _validate_tables(dataset)
    counts: dict[str, int] = {}
    with engine.begin() as connection:
        for table in SOURCE_TABLES:
            rows = dataset.get(table, ())
            counts[table] = len(rows)
            if rows:
                _insert_rows(connection, table, rows, upsert=True)
    return counts


def _validate_tables(dataset: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
    unexpected = set(dataset).difference(SOURCE_TABLES)
    if unexpected:
        raise ValueError(f"Unsupported source tables: {', '.join(sorted(unexpected))}.")


def _insert_rows(connection: Any, table: str, rows: Sequence[Mapping[str, Any]], upsert: bool) -> None:
    columns = tuple(rows[0].keys())
    if any(tuple(row.keys()) != columns for row in rows):
        raise ValueError(f"All {table} rows must have the same columns.")
    if not columns or "id" not in columns:
        raise ValueError(f"Rows for {table} must include their primary key.")
    allowed = {
        "customers": {"id", "full_name", "email", "phone", "created_at", "updated_at"},
        "products": {"id", "sku", "name", "category", "price", "cost", "is_active", "created_at", "updated_at"},
        "orders": {"id", "customer_id", "status", "subtotal", "tax_amount", "shipping_amount", "total_amount", "ordered_at", "created_at", "updated_at"},
        "order_items": {"id", "order_id", "product_id", "quantity", "unit_price", "line_total", "created_at", "updated_at"},
        "payments": {"id", "order_id", "amount", "method", "status", "paid_at", "created_at", "updated_at"},
        "inventory": {"id", "product_id", "warehouse_code", "quantity_on_hand", "quantity_reserved", "created_at", "updated_at"},
        "shipments": {"id", "order_id", "carrier", "tracking_number", "status", "shipped_at", "delivered_at", "created_at", "updated_at"},
        "returns": {"id", "order_item_id", "quantity", "reason", "status", "refund_amount", "requested_at", "created_at", "updated_at"},
    }
    if table not in allowed or not set(columns).issubset(allowed[table]):
        raise ValueError(f"Unsupported columns for source.{table}.")

    col_sql = ", ".join(f'"{column}"' for column in columns)
    value_sql = ", ".join(f":{column}" for column in columns)
    sql = f'INSERT INTO source."{table}" ({col_sql}) VALUES ({value_sql})'
    if upsert:
        updates = [column for column in columns if column != "id"]
        if not updates:
            raise ValueError("Upserts require at least one non-key column.")
        update_sql = ", ".join(
            f'"{column}" = EXCLUDED."{column}"' for column in updates
        )
        sql += f' ON CONFLICT ("id") DO UPDATE SET {update_sql}'
    connection.execute(text(sql), [dict(row) for row in rows])
