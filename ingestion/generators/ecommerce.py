"""Generate related, clean e-commerce source records."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from random import Random
from typing import Any
from uuid import UUID

from faker import Faker

Dataset = dict[str, list[dict[str, Any]]]
SOURCE_TABLES = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "inventory",
    "shipments",
    "returns",
)


@dataclass(frozen=True)
class GenerationConfig:
    """Record volumes for a generated initial or incremental dataset."""

    customers: int = 100
    products: int = 50
    orders: int = 250
    min_items_per_order: int = 1
    max_items_per_order: int = 5

    def __post_init__(self) -> None:
        if min(self.customers, self.products, self.orders) < 0:
            raise ValueError("Record volumes cannot be negative.")
        if self.max_items_per_order < self.min_items_per_order or self.min_items_per_order < 1:
            raise ValueError("Item limits must satisfy 1 <= min_items_per_order <= max_items_per_order.")
        if self.orders and (self.customers == 0 or self.products == 0):
            raise ValueError("Orders require at least one customer and one product.")


class EcommerceDataGenerator:
    """Create reproducible related data using a seeded Faker instance."""

    ORDER_STATUSES = ("pending", "processing", "shipped", "delivered", "cancelled")
    PAYMENT_METHODS = ("credit_card", "debit_card", "paypal", "gift_card")
    PAYMENT_STATUSES = ("authorized", "captured", "failed", "refunded")
    SHIPMENT_STATUSES = ("label_created", "in_transit", "delivered", "exception")
    RETURN_STATUSES = ("requested", "approved", "rejected", "received", "refunded")
    CATEGORIES = ("apparel", "beauty", "books", "electronics", "home", "sports")
    CENT = Decimal("0.01")

    def __init__(self, seed: int | None = None) -> None:
        self.fake = Faker()
        if seed is not None:
            self.fake.seed_instance(seed)
        self.random = Random(seed)

    def _now(self) -> datetime:
        return datetime.now(UTC)

    def _new_id(self) -> UUID:
        return UUID(int=self.random.getrandbits(128), version=4)

    def _past_time(self, end: datetime, days: int = 365) -> datetime:
        return end - timedelta(
            seconds=self.random.randint(0, days * 24 * 60 * 60)
        )

    def _money(self, value: Decimal) -> Decimal:
        return value.quantize(self.CENT, rounding=ROUND_HALF_UP)

    def generate_initial(self, config: GenerationConfig) -> Dataset:
        """Create a clean initial dataset with all foreign keys resolved."""
        now = self._now()
        customers = [self._customer(now) for _ in range(config.customers)]
        products = [self._product(now) for _ in range(config.products)]
        return self._generate_orders(
            customers,
            products,
            config.orders,
            config.min_items_per_order,
            config.max_items_per_order,
            now,
            include_dimensions=True,
        )

    def generate_incremental(
        self,
        customer_ids: Sequence[UUID],
        products: Sequence[Mapping[str, Any]],
        order_count: int,
        min_items_per_order: int = 1,
        max_items_per_order: int = 5,
        anchor: datetime | None = None,
    ) -> Dataset:
        """Create new orders and dependent records against existing source IDs."""
        if order_count < 0:
            raise ValueError("order_count cannot be negative.")
        if order_count and (not customer_ids or not products):
            raise ValueError("Incremental orders require existing customers and products.")
        if min_items_per_order < 1 or max_items_per_order < min_items_per_order:
            raise ValueError("Invalid item count limits.")
        now = anchor or self._now()
        product_records = [dict(product) for product in products]
        customers = [{"id": customer_id} for customer_id in customer_ids]
        return self._generate_orders(
            customers,
            product_records,
            order_count,
            min_items_per_order,
            max_items_per_order,
            now,
            include_dimensions=False,
        )

    def generate_updates(
        self,
        customers: Sequence[Mapping[str, Any]],
        products: Sequence[Mapping[str, Any]],
        count: int,
    ) -> Dataset:
        """Return full customer/product rows with existing IDs and changed values."""
        if count < 0:
            raise ValueError("count cannot be negative.")
        if count and (not customers or not products):
            raise ValueError("Updates require existing customer and product rows.")
        now = self._now()
        updated_customers: list[dict[str, Any]] = []
        updated_products: list[dict[str, Any]] = []
        for customer in self.random.sample(list(customers), k=min(count, len(customers))):
            row = dict(customer)
            row["phone"] = self.fake.phone_number()[:40]
            row["updated_at"] = now
            updated_customers.append(row)
        for product in self.random.sample(list(products), k=min(count, len(products))):
            row = dict(product)
            row["price"] = self._money(Decimal(str(row["price"])) * Decimal("1.05"))
            row["updated_at"] = now
            updated_products.append(row)
        return {
            "customers": updated_customers,
            "products": updated_products,
        }

    def _customer(self, now: datetime) -> dict[str, Any]:
        created_at = self._past_time(now)
        return {
            "id": self._new_id(),
            "full_name": self.fake.name()[:200],
            "email": self.fake.unique.email()[:320],
            "phone": self.fake.phone_number()[:40],
            "created_at": created_at,
            "updated_at": created_at,
        }

    def _product(self, now: datetime) -> dict[str, Any]:
        created_at = self._past_time(now)
        price = self._money(Decimal(str(self.random.uniform(4.99, 999.99))))
        return {
            "id": self._new_id(),
            "sku": self.fake.unique.bothify(text="SKU-########"),
            "name": self.fake.catch_phrase()[:200],
            "category": self.random.choice(self.CATEGORIES),
            "price": price,
            "cost": self._money(price * Decimal(str(self.random.uniform(0.35, 0.75)))),
            "is_active": self.random.random() >= 0.05,
            "created_at": created_at,
            "updated_at": created_at,
        }

    def _generate_orders(
        self,
        customers: Sequence[Mapping[str, Any]],
        products: Sequence[Mapping[str, Any]],
        count: int,
        min_items: int,
        max_items: int,
        now: datetime,
        include_dimensions: bool,
    ) -> Dataset:
        result: Dataset = {table: [] for table in SOURCE_TABLES}
        if include_dimensions:
            result["customers"] = [dict(row) for row in customers]
            result["products"] = [dict(row) for row in products]

        for _ in range(count):
            order_id = self._new_id()
            ordered_at = (
                now - timedelta(minutes=self.random.randint(0, 60))
                if not include_dimensions
                else self._past_time(now, days=180)
            )
            customer = self.random.choice(customers)
            item_count = min(max_items, len(products))
            if item_count < min_items:
                raise ValueError("Not enough products to satisfy min_items_per_order.")
            selected_products = self.random.sample(
                list(products), self.random.randint(min_items, item_count)
            )
            order_items = []
            subtotal = Decimal("0.00")
            for product in selected_products:
                quantity = self.random.randint(1, 4)
                unit_price = Decimal(str(product["price"]))
                line_total = self._money(unit_price * quantity)
                item = {
                    "id": self._new_id(),
                    "order_id": order_id,
                    "product_id": product["id"],
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "line_total": line_total,
                    "created_at": ordered_at,
                    "updated_at": ordered_at,
                }
                order_items.append(item)
                subtotal += line_total
            subtotal = self._money(subtotal)
            tax = self._money(subtotal * Decimal("0.08"))
            shipping = Decimal("0.00") if subtotal >= Decimal("100.00") else Decimal("7.99")
            total = subtotal + tax + shipping
            status = self.random.choice(self.ORDER_STATUSES)
            result["orders"].append(
                {
                    "id": order_id,
                    "customer_id": customer["id"],
                    "status": status,
                    "subtotal": subtotal,
                    "tax_amount": tax,
                    "shipping_amount": shipping,
                    "total_amount": total,
                    "ordered_at": ordered_at,
                    "created_at": ordered_at,
                    "updated_at": ordered_at,
                }
            )
            result["order_items"].extend(order_items)

            payment_status = self.random.choice(self.PAYMENT_STATUSES)
            result["payments"].append(
                {
                    "id": self._new_id(),
                    "order_id": order_id,
                    "amount": total,
                    "method": self.random.choice(self.PAYMENT_METHODS),
                    "status": payment_status,
                    "paid_at": ordered_at if payment_status in ("captured", "refunded") else None,
                    "created_at": ordered_at,
                    "updated_at": ordered_at,
                }
            )
            result["shipments"].append(self._shipment(order_id, status, ordered_at))
            if self.random.random() < 0.08:
                item = self.random.choice(order_items)
                quantity = self.random.randint(1, item["quantity"])
                result["returns"].append(
                    {
                        "id": self._new_id(),
                        "order_item_id": item["id"],
                        "quantity": quantity,
                        "reason": self.fake.sentence(nb_words=5)[:200],
                        "status": self.random.choice(self.RETURN_STATUSES),
                        "refund_amount": self._money(item["unit_price"] * quantity),
                        "requested_at": ordered_at + timedelta(days=self.random.randint(1, 45)),
                        "created_at": ordered_at,
                        "updated_at": ordered_at,
                    }
                )

        if include_dimensions:
            for product in products:
                created_at = product["created_at"]
                quantity = self.random.randint(0, 500)
                result["inventory"].append(
                    {
                        "id": self._new_id(),
                        "product_id": product["id"],
                        "warehouse_code": self.random.choice(("WH-EAST", "WH-CENTRAL", "WH-WEST")),
                        "quantity_on_hand": quantity,
                        "quantity_reserved": self.random.randint(0, quantity),
                        "created_at": created_at,
                        "updated_at": now,
                    }
                )
        return result

    def _shipment(self, order_id: UUID, order_status: str, ordered_at: datetime) -> dict[str, Any]:
        status = "delivered" if order_status == "delivered" else self.random.choice(self.SHIPMENT_STATUSES[:3])
        now = self._now()
        shipped_at = min(ordered_at + timedelta(hours=self.random.randint(1, 48)), now)
        delivered_at = (
            min(shipped_at + timedelta(days=self.random.randint(1, 8)), now)
            if status == "delivered"
            else None
        )
        return {
            "id": self._new_id(),
            "order_id": order_id,
            "carrier": self.random.choice(("DHL", "FedEx", "UPS", "USPS")),
            "tracking_number": self.fake.unique.bothify(text="TRK-??????????"),
            "status": status,
            "shipped_at": shipped_at,
            "delivered_at": delivered_at,
            "created_at": ordered_at,
            "updated_at": delivered_at or shipped_at,
        }


def record_counts(dataset: Mapping[str, Iterable[Mapping[str, Any]]]) -> dict[str, int]:
    """Return a table-to-row-count summary for CLI output and tests."""
    return {table: sum(1 for _ in records) for table, records in dataset.items()}
