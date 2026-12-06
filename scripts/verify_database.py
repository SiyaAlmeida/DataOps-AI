"""Report source row counts, orphan references, and a rollback-safe FK check."""

from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from backend.app.database import engine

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
ORPHAN_QUERIES = {
    "orders.customer_id": (
        "SELECT count(*) FROM source.orders o "
        "LEFT JOIN source.customers c ON c.id = o.customer_id WHERE c.id IS NULL"
    ),
    "order_items.order_id": (
        "SELECT count(*) FROM source.order_items i "
        "LEFT JOIN source.orders o ON o.id = i.order_id WHERE o.id IS NULL"
    ),
    "order_items.product_id": (
        "SELECT count(*) FROM source.order_items i "
        "LEFT JOIN source.products p ON p.id = i.product_id WHERE p.id IS NULL"
    ),
    "payments.order_id": (
        "SELECT count(*) FROM source.payments p "
        "LEFT JOIN source.orders o ON o.id = p.order_id WHERE o.id IS NULL"
    ),
    "inventory.product_id": (
        "SELECT count(*) FROM source.inventory i "
        "LEFT JOIN source.products p ON p.id = i.product_id WHERE p.id IS NULL"
    ),
    "shipments.order_id": (
        "SELECT count(*) FROM source.shipments s "
        "LEFT JOIN source.orders o ON o.id = s.order_id WHERE o.id IS NULL"
    ),
    "returns.order_item_id": (
        "SELECT count(*) FROM source.returns r "
        "LEFT JOIN source.order_items i ON i.id = r.order_item_id WHERE i.id IS NULL"
    ),
}


def verify_database() -> None:
    """Run read-only relationship checks and test FK rejection in a rollback."""
    with engine.begin() as connection:
        for table in SOURCE_TABLES:
            count = connection.execute(text(f"SELECT count(*) FROM source.{table}")).scalar_one()
            print(f"{table}: {count}")

        orphan_counts = {
            relationship: connection.execute(text(query)).scalar_one()
            for relationship, query in ORPHAN_QUERIES.items()
        }
        for relationship, count in orphan_counts.items():
            print(f"orphan {relationship}: {count}")
        if any(orphan_counts.values()):
            raise RuntimeError("Foreign-key relationship verification found orphan rows.")

        savepoint = connection.begin_nested()
        try:
            connection.execute(
                text(
                    "INSERT INTO source.orders "
                    "(id, customer_id, status, subtotal, tax_amount, shipping_amount, total_amount, ordered_at) "
                    "VALUES (:id, :customer_id, 'pending', 0, 0, 0, 0, now())"
                ),
                {"id": uuid4(), "customer_id": uuid4()},
            )
        except IntegrityError:
            savepoint.rollback()
            print("foreign-key rejection: passed")
        else:
            savepoint.rollback()
            raise RuntimeError("Foreign-key verification failed: invalid customer reference was accepted.")


if __name__ == "__main__":
    verify_database()
