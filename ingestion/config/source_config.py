"""Dataset and connector configuration shared by the CLI and ingestion engine."""

from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from uuid import UUID

FieldType = type[Any] | str


@dataclass(frozen=True)
class DatasetSpec:
    """Target mapping and validation contract for one source dataset."""

    name: str
    schema: str
    table: str
    primary_key: tuple[str, ...]
    fields: dict[str, FieldType]
    required: frozenset[str]
    watermark_column: str | None = "updated_at"
    tie_breaker: str | None = "id"
    unique_keys: tuple[tuple[str, ...], ...] = ()


def _spec(
    name: str,
    fields: dict[str, FieldType],
    required: set[str],
    watermark_column: str | None = "updated_at",
    primary_key: tuple[str, ...] = ("id",),
    unique_keys: tuple[tuple[str, ...], ...] = (),
) -> DatasetSpec:
    return DatasetSpec(
        name=name,
        schema="source",
        table=name,
        primary_key=primary_key,
        fields=fields,
        required=frozenset(required),
        watermark_column=watermark_column,
        tie_breaker=primary_key[0],
        unique_keys=(primary_key, *unique_keys),
    )


DATASETS = {
    "customers": _spec("customers", {
        "id": UUID, "full_name": str, "email": str, "phone": str,
        "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "full_name", "email", "created_at", "updated_at"}, unique_keys=(("email",),)),
    "products": _spec("products", {
        "id": UUID, "sku": str, "name": str, "category": str, "price": Decimal,
        "cost": Decimal, "is_active": bool, "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "sku", "name", "category", "price", "cost", "created_at", "updated_at"}, unique_keys=(("sku",),)),
    "orders": _spec("orders", {
        "id": UUID, "customer_id": UUID, "status": str, "subtotal": Decimal,
        "tax_amount": Decimal, "shipping_amount": Decimal, "total_amount": Decimal,
        "ordered_at": "datetime", "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "customer_id", "status", "subtotal", "tax_amount", "shipping_amount", "total_amount", "ordered_at", "created_at", "updated_at"}),
    "order_items": _spec("order_items", {
        "id": UUID, "order_id": UUID, "product_id": UUID, "quantity": int,
        "unit_price": Decimal, "line_total": Decimal, "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "order_id", "product_id", "quantity", "unit_price", "line_total", "created_at", "updated_at"}, unique_keys=(("order_id", "product_id"),)),
    "payments": _spec("payments", {
        "id": UUID, "order_id": UUID, "amount": Decimal, "method": str, "status": str,
        "paid_at": "datetime", "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "order_id", "amount", "method", "status", "created_at", "updated_at"}),
    "inventory": _spec("inventory", {
        "id": UUID, "product_id": UUID, "warehouse_code": str, "quantity_on_hand": int,
        "quantity_reserved": int, "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "product_id", "warehouse_code", "quantity_on_hand", "quantity_reserved", "created_at", "updated_at"}, unique_keys=(("product_id", "warehouse_code"),)),
    "shipments": _spec("shipments", {
        "id": UUID, "order_id": UUID, "carrier": str, "tracking_number": str, "status": str,
        "shipped_at": "datetime", "delivered_at": "datetime", "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "order_id", "carrier", "tracking_number", "status", "created_at", "updated_at"}, unique_keys=(("tracking_number",),)),
    "returns": _spec("returns", {
        "id": UUID, "order_item_id": UUID, "quantity": int, "reason": str, "status": str,
        "refund_amount": Decimal, "requested_at": "datetime", "created_at": "datetime", "updated_at": "datetime",
    }, {"id", "order_item_id", "quantity", "reason", "status", "refund_amount", "requested_at", "created_at", "updated_at"}),
}


def get_dataset(name: str) -> DatasetSpec:
    """Return a known target mapping; unknown datasets are never interpolated into SQL."""
    try:
        return DATASETS[name]
    except KeyError as exc:
        raise ValueError(f"Unknown dataset {name!r}. Available: {', '.join(sorted(DATASETS))}") from exc
