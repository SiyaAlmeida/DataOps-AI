"""Dataset contracts and Spark expressions for Bronze-to-Silver processing."""

from typing import Any

from ingestion.config.source_config import DatasetSpec
from processing.spark.transformations.inventory import INVENTORY_FOREIGN_KEYS
from processing.spark.transformations.orders import (
    ORDER_FOREIGN_KEYS,
    ORDER_ITEM_FOREIGN_KEYS,
    ORDER_STATUSES,
)
from processing.spark.transformations.payments import (
    PAYMENT_FOREIGN_KEYS,
    PAYMENT_STATUSES,
)

FOREIGN_KEYS = {
    **ORDER_FOREIGN_KEYS,
    **ORDER_ITEM_FOREIGN_KEYS,
    **PAYMENT_FOREIGN_KEYS,
    **INVENTORY_FOREIGN_KEYS,
    "shipments": {"order_id": ("orders", "id")},
    "returns": {"order_item_id": ("order_items", "id")},
}
STATUSES = {
    "orders": ORDER_STATUSES,
    "payments": PAYMENT_STATUSES,
    "shipments": ("label_created", "in_transit", "delivered", "exception"),
    "returns": ("requested", "approved", "rejected", "received", "refunded"),
}
AMOUNT_FIELDS = {
    "price",
    "cost",
    "amount",
    "subtotal",
    "tax_amount",
    "shipping_amount",
    "total_amount",
    "unit_price",
    "line_total",
    "refund_amount",
}
NONNEGATIVE_QUANTITY_FIELDS = {"quantity_on_hand", "quantity_reserved"}


def expected_columns(spec: DatasetSpec) -> list[str]:
    return sorted(spec.fields)


def source_field_type(field_type: Any) -> str:
    if field_type == "datetime":
        return "timestamp"
    if field_type is int:
        return "integer"
    if field_type is bool:
        return "boolean"
    if field_type.__name__ == "Decimal":
        return "decimal(12,2)"
    return "string"
