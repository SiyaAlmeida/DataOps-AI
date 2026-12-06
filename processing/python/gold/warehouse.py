"""Transactional full-snapshot publisher for Gold facts, dimensions, and marts."""

import re
from typing import Any

from sqlalchemy import Engine, text

from processing.python.gold.analytics import TABLE_ORDER

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class WarehousePublisher:
    """Replace the current Gold snapshot atomically in PostgreSQL."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def publish(self, datasets: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
        unknown = set(datasets).difference(TABLE_ORDER)
        if unknown:
            raise ValueError(f"Unknown Gold tables: {', '.join(sorted(unknown))}.")
        counts = {name: len(datasets.get(name, [])) for name in TABLE_ORDER}
        with self.engine.begin() as connection:
            for name in reversed(TABLE_ORDER):
                self._validate_identifier(name)
                connection.execute(text(f'DELETE FROM warehouse."{name}"'))
            for name in TABLE_ORDER:
                rows = datasets.get(name, [])
                if rows:
                    self._upsert_rows(connection, name, rows)
        return counts

    @staticmethod
    def _validate_identifier(value: str) -> None:
        if not IDENTIFIER.fullmatch(value):
            raise ValueError(f"Unsafe Gold table identifier {value!r}.")

    def _upsert_rows(self, connection: Any, table: str, rows: list[dict[str, Any]]) -> None:
        columns = tuple(rows[0])
        if any(tuple(row) != columns for row in rows):
            raise ValueError(f"Gold rows in {table} have inconsistent columns.")
        if not columns:
            return
        self._validate_identifier(table)
        for column in columns:
            self._validate_identifier(column)
        primary_key = {
            "dim_customers": ("customer_id",),
            "dim_products": ("product_id",),
            "dim_date": ("date_key",),
            "fact_orders": ("order_id",),
            "fact_payments": ("payment_id",),
            "fact_inventory": ("inventory_id",),
            "fact_shipments": ("shipment_id",),
            "fact_returns": ("return_id",),
            "mart_daily_sales": ("sales_date",),
            "mart_monthly_revenue": ("month_start",),
            "mart_product_performance": ("product_id",),
            "mart_customer_purchasing": ("customer_id",),
            "mart_payment_status": ("status",),
            "mart_inventory_summary": ("product_id", "warehouse_code"),
            "mart_return_analysis": ("status",),
        }[table]
        columns_sql = ", ".join(f'"{column}"' for column in columns)
        values_sql = ", ".join(f":{column}" for column in columns)
        conflict = ", ".join(f'"{column}"' for column in primary_key)
        updates = [column for column in columns if column not in primary_key]
        if not updates:
            statement = (
                f'INSERT INTO warehouse."{table}" ({columns_sql}) VALUES ({values_sql}) '
                f"ON CONFLICT ({conflict}) DO NOTHING"
            )
        else:
            update_sql = ", ".join(
                f'"{column}" = EXCLUDED."{column}"' for column in updates
            )
            statement = (
                f'INSERT INTO warehouse."{table}" ({columns_sql}) VALUES ({values_sql}) '
                f"ON CONFLICT ({conflict}) DO UPDATE SET {update_sql}"
            )
        connection.execute(text(statement), rows)
