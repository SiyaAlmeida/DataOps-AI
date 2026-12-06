"""Pure-Python Gold dimensional model and business aggregations."""

import calendar
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

TABLE_ORDER = (
    "dim_customers",
    "dim_products",
    "dim_date",
    "fact_orders",
    "fact_payments",
    "fact_inventory",
    "fact_shipments",
    "fact_returns",
    "mart_daily_sales",
    "mart_monthly_revenue",
    "mart_product_performance",
    "mart_customer_purchasing",
    "mart_payment_status",
    "mart_inventory_summary",
    "mart_return_analysis",
)


def build_gold(silver: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    """Build facts/dimensions and independent-grain marts from clean Silver rows."""
    customers = _dedupe(silver.get("customers", []))
    products = _dedupe(silver.get("products", []))
    orders = _dedupe(silver.get("orders", []))
    items = _dedupe(silver.get("order_items", []))
    payments = _dedupe(silver.get("payments", []))
    inventory = _dedupe(silver.get("inventory", []))
    shipments = _dedupe(silver.get("shipments", []))
    returns = _dedupe(silver.get("returns", []))

    product_by_id = {str(row["id"]): row for row in products}
    order_by_id = {str(row["id"]): row for row in orders}
    item_by_id = {str(row["id"]): row for row in items}
    items_by_order: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in items:
        items_by_order[str(item["order_id"])].append(item)

    dates: set[date] = set()
    for order in orders:
        dates.add(_as_datetime(order["ordered_at"]).date())
    for row in inventory:
        dates.add(_as_datetime(row["updated_at"]).date())
    for row in returns:
        dates.add(_as_datetime(row["requested_at"]).date())
    dim_dates = [_date_dimension(day) for day in sorted(dates)]
    date_keys = {row["calendar_date"]: row["date_key"] for row in dim_dates}

    fact_orders = []
    daily: dict[date, dict[str, Any]] = {}
    monthly: dict[date, dict[str, Any]] = {}
    customer_metrics: dict[str, dict[str, Any]] = {}
    for order in orders:
        ordered_at = _as_datetime(order["ordered_at"])
        order_date = ordered_at.date()
        customer_id = str(order["customer_id"])
        order_items = items_by_order.get(str(order["id"]), [])
        fact_orders.append(
            {
                "order_id": order["id"],
                "customer_id": order["customer_id"],
                "order_date_key": date_keys[order_date],
                "status": order["status"],
                "subtotal": _decimal(order["subtotal"]),
                "tax_amount": _decimal(order["tax_amount"]),
                "shipping_amount": _decimal(order["shipping_amount"]),
                "total_amount": _decimal(order["total_amount"]),
                "item_count": len(order_items),
                "quantity_total": sum(int(item["quantity"]) for item in order_items),
                "ordered_at": ordered_at,
            }
        )
        if order["status"] == "cancelled":
            continue
        day = daily.setdefault(order_date, _sales_row(order_date))
        day["order_count"] += 1
        day["item_quantity"] += sum(int(item["quantity"]) for item in order_items)
        day["subtotal"] += _decimal(order["subtotal"])
        day["tax_amount"] += _decimal(order["tax_amount"])
        day["shipping_amount"] += _decimal(order["shipping_amount"])
        day["gross_revenue"] += _decimal(order["total_amount"])
        month_start = order_date.replace(day=1)
        month = monthly.setdefault(
            month_start,
            {"month_start": month_start, "order_count": 0, "gross_revenue": Decimal("0.00")},
        )
        month["order_count"] += 1
        month["gross_revenue"] += _decimal(order["total_amount"])
        customer = customer_metrics.setdefault(
            customer_id,
            {
                "customer_id": order["customer_id"],
                "order_count": 0,
                "lifetime_revenue": Decimal("0.00"),
                "first_order_at": ordered_at,
                "last_order_at": ordered_at,
            },
        )
        customer["order_count"] += 1
        customer["lifetime_revenue"] += _decimal(order["total_amount"])
        customer["first_order_at"] = min(customer["first_order_at"], ordered_at)
        customer["last_order_at"] = max(customer["last_order_at"], ordered_at)

    product_metrics: dict[str, dict[str, Any]] = {}
    for item in items:
        parent_order = order_by_id.get(str(item["order_id"]))
        if not parent_order or parent_order["status"] == "cancelled":
            continue
        product_id = str(item["product_id"])
        metric = product_metrics.setdefault(
            product_id,
            {"product_id": item["product_id"], "units_sold": 0, "order_ids": set(), "item_revenue": Decimal("0.00")},
        )
        metric["units_sold"] += int(item["quantity"])
        metric["order_ids"].add(str(item["order_id"]))
        metric["item_revenue"] += _decimal(item["line_total"])

    fact_returns = []
    for ret in returns:
        item = item_by_id.get(str(ret["order_item_id"]))
        if not item:
            continue
        fact_returns.append(
            {
                "return_id": ret["id"],
                "order_id": item["order_id"],
                "product_id": item["product_id"],
                "requested_date_key": date_keys[_as_datetime(ret["requested_at"]).date()],
                "status": ret["status"],
                "quantity": int(ret["quantity"]),
                "refund_amount": _decimal(ret["refund_amount"]),
            }
        )

    return_analysis: dict[str, dict[str, Any]] = {}
    for ret in fact_returns:
        row = return_analysis.setdefault(
            ret["status"],
            {"status": ret["status"], "return_count": 0, "returned_quantity": 0, "refund_amount": Decimal("0.00")},
        )
        row["return_count"] += 1
        row["returned_quantity"] += ret["quantity"]
        row["refund_amount"] += ret["refund_amount"]

    payment_status: dict[str, dict[str, Any]] = {}
    for payment in payments:
        status = payment["status"]
        row = payment_status.setdefault(status, {"status": status, "payment_count": 0, "amount": Decimal("0.00")})
        row["payment_count"] += 1
        row["amount"] += _decimal(payment["amount"])

    inventory_summary: dict[tuple[str, str], dict[str, Any]] = {}
    for record in inventory:
        key = (str(record["product_id"]), record["warehouse_code"])
        current = inventory_summary.setdefault(
            key,
            {
                "product_id": record["product_id"],
                "warehouse_code": record["warehouse_code"],
                "quantity_on_hand": 0,
                "quantity_reserved": 0,
                "available_quantity": 0,
            },
        )
        current["quantity_on_hand"] += int(record["quantity_on_hand"])
        current["quantity_reserved"] += int(record["quantity_reserved"])
        current["available_quantity"] += int(record["quantity_on_hand"]) - int(record["quantity_reserved"])

    output: dict[str, list[dict[str, Any]]] = {
        "dim_customers": [
            {
                "customer_id": row["id"], "full_name": row["full_name"], "email": row["email"],
                "created_at": _as_datetime(row["created_at"]), "updated_at": _as_datetime(row["updated_at"]),
            }
            for row in customers
        ],
        "dim_products": [
            {
                "product_id": row["id"], "sku": row["sku"], "product_name": row["name"],
                "category": row["category"], "price": _decimal(row["price"]), "cost": _decimal(row["cost"]),
                "is_active": row["is_active"], "updated_at": _as_datetime(row["updated_at"]),
            }
            for row in products
        ],
        "dim_date": dim_dates,
        "fact_orders": fact_orders,
        "fact_payments": [
            {
                "payment_id": row["id"], "order_id": row["order_id"], "status": row["status"],
                "method": row["method"], "amount": _decimal(row["amount"]),
                "paid_at": _as_datetime(row["paid_at"]) if row.get("paid_at") else None,
            }
            for row in payments
            if str(row["order_id"]) in order_by_id
        ],
        "fact_inventory": [
            {
                "inventory_id": row["id"], "product_id": row["product_id"],
                "snapshot_date_key": date_keys[_as_datetime(row["updated_at"]).date()],
                "warehouse_code": row["warehouse_code"], "quantity_on_hand": int(row["quantity_on_hand"]),
                "quantity_reserved": int(row["quantity_reserved"]),
            }
            for row in inventory
            if str(row["product_id"]) in product_by_id
        ],
        "fact_shipments": [
            {
                "shipment_id": row["id"], "order_id": row["order_id"], "status": row["status"],
                "carrier": row["carrier"],
                "shipped_at": _as_datetime(row["shipped_at"]) if row.get("shipped_at") else None,
                "delivered_at": _as_datetime(row["delivered_at"]) if row.get("delivered_at") else None,
            }
            for row in shipments
            if str(row["order_id"]) in order_by_id
        ],
        "fact_returns": fact_returns,
        "mart_daily_sales": [daily[day] for day in sorted(daily)],
        "mart_monthly_revenue": [
            {
                **row,
                "average_order_value": row["gross_revenue"] / row["order_count"],
            }
            for _, row in sorted(monthly.items())
        ],
        "mart_product_performance": [
            {
                "product_id": row["product_id"],
                "units_sold": row["units_sold"],
                "order_count": len(row["order_ids"]),
                "item_revenue": row["item_revenue"],
            }
            for _, row in sorted(product_metrics.items())
        ],
        "mart_customer_purchasing": [
            {
                **row,
                "average_order_value": row["lifetime_revenue"] / row["order_count"],
            }
            for _, row in sorted(customer_metrics.items())
        ],
        "mart_payment_status": list(payment_status.values()),
        "mart_inventory_summary": list(inventory_summary.values()),
        "mart_return_analysis": list(return_analysis.values()),
    }
    return output


def _dedupe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_id: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = str(row["id"])
        existing = by_id.get(key)
        if existing is None or _updated_at(row) >= _updated_at(existing):
            by_id[key] = row
    return list(by_id.values())


def _updated_at(row: dict[str, Any]) -> datetime:
    value = row.get("updated_at", row.get("created_at"))
    return _as_datetime(value) if value else datetime.min


def _as_datetime(value: Any) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed


def _decimal(value: Any) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"))


def _date_dimension(day: date) -> dict[str, Any]:
    return {
        "date_key": int(day.strftime("%Y%m%d")),
        "calendar_date": day,
        "year": day.year,
        "quarter": (day.month - 1) // 3 + 1,
        "month": day.month,
        "month_name": calendar.month_name[day.month],
        "day_of_month": day.day,
        "day_of_week": day.isoweekday(),
        "is_weekend": day.isoweekday() >= 6,
    }


def _sales_row(day: date) -> dict[str, Any]:
    return {
        "sales_date": day,
        "order_count": 0,
        "item_quantity": 0,
        "subtotal": Decimal("0.00"),
        "tax_amount": Decimal("0.00"),
        "shipping_amount": Decimal("0.00"),
        "gross_revenue": Decimal("0.00"),
    }
