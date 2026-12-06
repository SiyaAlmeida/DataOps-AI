"""Business rules derived from the source schema and synthetic data generator."""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from data_quality.utils.quality_helpers import as_decimal, unwrap_record

CENT = Decimal("0.01")


def order_components(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    failures = []
    tolerance = Decimal(str(rule.get("tolerance", "0.01")))
    for index, envelope in enumerate(records):
        row = unwrap_record(envelope)
        parts = [
            as_decimal(row.get(column))
            for column in ("subtotal", "tax_amount", "shipping_amount", "total_amount")
        ]
        if any(value is None for value in parts):
            continue
        subtotal, tax, shipping, total = parts
        if abs(total - subtotal - tax - shipping) > tolerance:
            failures.append(
                {
                    "row": index + 1,
                    "order_id": str(row.get("id")),
                    "reason": "total_amount does not equal subtotal + tax + shipping",
                }
            )
    return len(records), failures, {"tolerance": str(tolerance)}


def order_pricing(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    failures = []
    tax_rate = Decimal(str(rule["tax_rate"]))
    free_shipping_minimum = Decimal(str(rule["free_shipping_minimum"]))
    standard_shipping = Decimal(str(rule["standard_shipping"]))
    for index, envelope in enumerate(records):
        row = unwrap_record(envelope)
        subtotal = as_decimal(row.get("subtotal"))
        tax = as_decimal(row.get("tax_amount"))
        shipping = as_decimal(row.get("shipping_amount"))
        if None in (subtotal, tax, shipping):
            continue
        expected_tax = (subtotal * tax_rate).quantize(CENT, rounding=ROUND_HALF_UP)
        expected_shipping = (
            Decimal("0.00") if subtotal >= free_shipping_minimum else standard_shipping
        )
        if tax != expected_tax or shipping != expected_shipping:
            failures.append(
                {
                    "row": index + 1,
                    "order_id": str(row.get("id")),
                    "expected_tax": str(expected_tax),
                    "actual_tax": str(tax),
                    "expected_shipping": str(expected_shipping),
                    "actual_shipping": str(shipping),
                    "reason": "order tax/shipping does not match configured generator rule",
                }
            )
    return (
        len(records),
        failures,
        {
            "tax_rate": str(tax_rate),
            "free_shipping_minimum": str(free_shipping_minimum),
            "standard_shipping": str(standard_shipping),
        },
    )


def order_items_subtotal(
    rule: Mapping[str, Any],
    orders: Sequence[Mapping[str, Any]],
    order_items: Sequence[Mapping[str, Any]],
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    totals: dict[str, Decimal] = defaultdict(lambda: Decimal(0))
    counts: dict[str, int] = defaultdict(int)
    for envelope in order_items:
        item = unwrap_record(envelope)
        order_id = str(item.get("order_id"))
        line_total = as_decimal(item.get("line_total"))
        if line_total is not None:
            totals[order_id] += line_total
            counts[order_id] += 1
    tolerance = Decimal(str(rule.get("tolerance", "0.01")))
    failures = []
    for index, envelope in enumerate(orders):
        order = unwrap_record(envelope)
        order_id = str(order.get("id"))
        subtotal = as_decimal(order.get("subtotal"))
        if not counts[order_id]:
            failures.append(
                {
                    "row": index + 1,
                    "order_id": order_id,
                    "reason": "order has no item rows",
                }
            )
        elif subtotal is not None and abs(subtotal - totals[order_id]) > tolerance:
            failures.append(
                {
                    "row": index + 1,
                    "order_id": order_id,
                    "subtotal": str(subtotal),
                    "item_total": str(totals[order_id]),
                    "reason": "subtotal does not equal summed order item line_total",
                }
            )
    return (
        len(orders),
        failures,
        {
            "item_rows": len(order_items),
            "tolerance": str(tolerance),
        },
    )


def order_item_total(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    failures = []
    tolerance = Decimal(str(rule.get("tolerance", "0.01")))
    for index, envelope in enumerate(records):
        row = unwrap_record(envelope)
        quantity = as_decimal(row.get("quantity"))
        unit_price = as_decimal(row.get("unit_price"))
        line_total = as_decimal(row.get("line_total"))
        if None in (quantity, unit_price, line_total):
            continue
        if abs(line_total - quantity * unit_price) > tolerance:
            failures.append(
                {
                    "row": index + 1,
                    "item_id": str(row.get("id")),
                    "reason": "line_total does not equal quantity * unit_price",
                }
            )
    return len(records), failures, {"tolerance": str(tolerance)}


def inventory_capacity(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    failures = []
    for index, envelope in enumerate(records):
        row = unwrap_record(envelope)
        on_hand = row.get("quantity_on_hand")
        reserved = row.get("quantity_reserved")
        if on_hand is not None and reserved is not None and reserved > on_hand:
            failures.append(
                {
                    "row": index + 1,
                    "inventory_id": str(row.get("id")),
                    "reason": "reserved quantity exceeds on-hand quantity",
                }
            )
    return len(records), failures, {}


def payment_date(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    required_statuses = set(rule["statuses_requiring_timestamp"])
    failures = []
    for index, envelope in enumerate(records):
        row = unwrap_record(envelope)
        if row.get("status") in required_statuses and not row.get(
            rule["timestamp_column"]
        ):
            failures.append(
                {
                    "row": index + 1,
                    "payment_id": str(row.get("id")),
                    "reason": f"{row.get('status')} payment requires {rule['timestamp_column']}",
                }
            )
    return (
        len(records),
        failures,
        {"statuses_requiring_timestamp": sorted(required_statuses)},
    )


def return_consistency(
    rule: Mapping[str, Any],
    records: Sequence[Mapping[str, Any]],
    order_items: Sequence[Mapping[str, Any]],
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    item_map = {}
    for envelope in order_items:
        row = unwrap_record(envelope)
        if row.get("id") is not None:
            item_map[str(row["id"])] = row
    failures = []
    tolerance = Decimal(str(rule.get("tolerance", "0.01")))
    for index, envelope in enumerate(records):
        returned = unwrap_record(envelope)
        item = item_map.get(str(returned.get("order_item_id")))
        if item is None:
            continue
        return_qty = as_decimal(returned.get("quantity"))
        item_qty = as_decimal(item.get("quantity"))
        unit_price = as_decimal(item.get("unit_price"))
        refund = as_decimal(returned.get("refund_amount"))
        if return_qty is not None and item_qty is not None and return_qty > item_qty:
            failures.append(
                {
                    "row": index + 1,
                    "return_id": str(returned.get("id")),
                    "reason": "return quantity exceeds the order item quantity",
                }
            )
        elif (
            return_qty is not None
            and unit_price is not None
            and refund is not None
            and abs(refund - return_qty * unit_price) > tolerance
        ):
            failures.append(
                {
                    "row": index + 1,
                    "return_id": str(returned.get("id")),
                    "reason": "refund amount does not equal item unit price times returned quantity",
                }
            )
    return (
        len(records),
        failures,
        {
            "related_dataset": "order_items",
            "tolerance": str(tolerance),
        },
    )
