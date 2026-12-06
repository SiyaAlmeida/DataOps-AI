"""Tests for immutable Bronze, Silver cleaning, Gold modeling, and recovery."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from ingestion.config.source_config import get_dataset
from ingestion.sources.base_connector import SourceRecord
from processing.python.bronze.writer import BronzeBatchWriter
from processing.python.gold.analytics import build_gold
from processing.python.gold.warehouse import WarehousePublisher
from processing.python.silver.pipeline import SilverPipeline
from processing.python.silver.transform import transform_batch
from storage.object_store import ParquetObjectStore


class MemoryTracker:
    def __init__(self) -> None:
        self.processed: set[tuple[Any, str, str]] = set()
        self.runs: list[dict[str, Any]] = []
        self.fail_next = False

    def is_processed(self, batch_id: Any, dataset: str, layer: str) -> bool:
        return (batch_id, dataset, layer) in self.processed

    def start(self, dataset: str, source_batch_id: Any, source: str, target: str, name: str) -> Any:
        run_id = uuid4()
        self.runs.append({"id": run_id, "dataset": dataset, "batch": source_batch_id, "target": target})
        return run_id

    def finish(
        self,
        run_id: Any,
        dataset: str,
        batch_id: Any,
        target: str,
        status: str,
        *_: Any,
        **__: Any,
    ) -> None:
        if self.fail_next:
            self.fail_next = False
            raise RuntimeError("simulated metadata outage")
        if status in {"succeeded", "partial"} and batch_id:
            self.processed.add((batch_id, dataset, target))


def customer_record(customer_id: str | None = None) -> dict[str, Any]:
    now = datetime.now(UTC)
    return {
        "id": customer_id or str(uuid4()),
        "full_name": "Ada Lovelace",
        "email": "ada@example.com",
        "phone": None,
        "created_at": now.isoformat(),
        "updated_at": now.isoformat(),
    }


def test_bronze_parquet_preserves_raw_payload_and_is_immutable(tmp_path: Path) -> None:
    store = ParquetObjectStore(backend="local", local_root=tmp_path)
    batch_id = uuid4()
    writer = BronzeBatchWriter(store, "customers", "csv", batch_id, "2026-12-01", batch_size=1)
    raw = {"Customer ID": "001", "email": "not normalized"}
    writer.write(SourceRecord(raw, "customers.csv:2"))
    assert len(writer.paths) == 1
    object_path = writer.paths[0]
    decoded = store.read_records(object_path)[0]
    assert decoded["_raw"] == raw
    assert decoded["_metadata"]["source_locator"] == "customers.csv:2"
    assert store.write_records(
        "bronze",
        "customers",
        "2026-12-01",
        batch_id,
        [decoded],
        immutable=True,
    ) == object_path
    with pytest.raises(ValueError, match="Unsafe medallion object path"):
        store.read_records("../../secrets.parquet")
    with pytest.raises(FileExistsError, match="immutable Bronze"):
        store.write_records(
            "bronze",
            "customers",
            "2026-12-01",
            batch_id,
            [{"_raw": raw}],
            immutable=True,
        )


def test_silver_standardizes_types_deduplicates_and_keeps_rejects() -> None:
    spec = get_dataset("customers")
    now = datetime.now(UTC)
    valid = customer_record(str(uuid4()))
    valid["full name"] = valid.pop("full_name")
    valid["updated_at"] = now.isoformat()
    valid["created_at"] = now.isoformat()
    duplicate = {**valid, "email": "changed@example.com"}
    missing = {**valid, "id": None}

    clean, rejected = transform_batch(
        [
            {"_raw": valid, "_metadata": {"source_locator": "file:1"}},
            {"_raw": duplicate, "_metadata": {"source_locator": "file:2"}},
            {"_raw": missing, "_metadata": {"source_locator": "file:3"}},
        ],
        spec,
    )
    assert len(clean) == 1
    assert clean[0]["full_name"] == "Ada Lovelace"
    assert clean[0]["updated_at"].tzinfo is not None
    assert len(rejected) == 2
    assert rejected[0]["_raw"] == duplicate
    assert all(row["_metadata"]["rejection_reason"] for row in rejected)


def test_silver_foreign_key_failures_are_explicit_rejections() -> None:
    spec = get_dataset("orders")
    now = datetime.now(UTC).isoformat()
    raw = {
        "id": str(uuid4()), "customer_id": str(uuid4()), "status": "PENDING",
        "subtotal": "10", "tax_amount": "1", "shipping_amount": "0",
        "total_amount": "11", "ordered_at": now, "created_at": now, "updated_at": now,
    }
    clean, rejected = transform_batch([{"_raw": raw, "_metadata": {}}], spec, {"customers": set()})
    assert clean == []
    assert "Foreign key" in rejected[0]["_metadata"]["rejection_reason"]


def test_silver_preserves_connector_rejection_without_promoting_record() -> None:
    record = customer_record()
    clean, rejected = transform_batch(
        [
            {
                "_raw": record,
                "_metadata": {
                    "source_locator": "feed.csv:4",
                    "source_rejection_reason": "CSV row had extra values",
                },
            }
        ],
        get_dataset("customers"),
    )
    assert clean == []
    assert rejected[0]["_raw"] == record
    assert rejected[0]["_metadata"]["rejection_reason"] == "CSV row had extra values"


def test_silver_rejects_invalid_status_and_duplicate_business_keys() -> None:
    now = datetime.now(UTC).isoformat()
    product_spec = get_dataset("products")
    base = {
        "sku": "DUP-1", "name": "Item", "category": "HOME GOODS", "price": "9.99",
        "cost": "2.00", "is_active": "true", "created_at": now, "updated_at": now,
    }
    clean, rejected = transform_batch(
        [
            {"_raw": {**base, "id": str(uuid4())}, "_metadata": {}},
            {"_raw": {**base, "id": str(uuid4()), "updated_at": (datetime.now(UTC) + timedelta(seconds=1)).isoformat()}, "_metadata": {}},
        ],
        product_spec,
    )
    assert len(clean) == 1
    assert clean[0]["category"] == "home_goods"
    assert len(rejected) == 1
    assert "Duplicate business key" in rejected[0]["_metadata"]["rejection_reason"]

    order_spec = get_dataset("orders")
    order = {
        "id": str(uuid4()), "customer_id": str(uuid4()), "status": "teleported",
        "subtotal": "1", "tax_amount": "0", "shipping_amount": "0", "total_amount": "1",
        "ordered_at": now, "created_at": now, "updated_at": now,
    }
    valid_orders, bad_orders = transform_batch(
        [{"_raw": order, "_metadata": {}}], order_spec, {"customers": {order["customer_id"]}}
    )
    assert valid_orders == []
    assert "Invalid orders status" in bad_orders[0]["_metadata"]["rejection_reason"]


def test_silver_incremental_processing_is_idempotent_and_retries_failed_runs(tmp_path: Path) -> None:
    store = ParquetObjectStore(backend="local", local_root=tmp_path)
    batch_id = uuid4()
    writer = BronzeBatchWriter(store, "customers", "test", batch_id, "2026-12-01")
    writer.write(SourceRecord(customer_record(), "test:1"))
    writer.flush()
    tracker = MemoryTracker()
    pipeline = SilverPipeline(store, engine=object(), tracker=tracker)
    tracker.fail_next = True
    with pytest.raises(RuntimeError, match="metadata outage"):
        pipeline.run(dataset="customers")
    assert not tracker.processed
    result = pipeline.run(dataset="customers")
    assert result == {"read": 1, "written": 1, "rejected": 0, "batches": 1}
    assert len(store.list_parquet("silver", "customers")) == 1
    assert pipeline.run(dataset="customers") == {"read": 0, "written": 0, "rejected": 0, "batches": 0}


def test_minio_connection_uses_client_and_bucket_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    import minio

    class FakeMinio:
        def __init__(self, endpoint: str, **kwargs: Any) -> None:
            self.endpoint = endpoint
            self.kwargs = kwargs

        def list_buckets(self) -> list[Any]:
            return []

        def bucket_exists(self, bucket: str) -> bool:
            return bucket == "configured-bucket"

        def make_bucket(self, bucket: str) -> None:
            raise AssertionError("Existing bucket should not be recreated.")

    monkeypatch.setattr(minio, "Minio", FakeMinio)
    store = ParquetObjectStore(
        backend="minio",
        endpoint="localhost:9000",
        access_key="access",
        secret_key="secret",
        bucket="configured-bucket",
        secure=False,
    )
    assert store.check_connection()
    store.ensure_bucket()
    assert store.client.endpoint == "localhost:9000"


def test_gold_aggregations_use_order_grain_for_revenue() -> None:
    customer_id, product_id, order_id, item_id = (uuid4() for _ in range(4))
    now = datetime(2026, 12, 1, tzinfo=UTC)
    silver = {
        "customers": [{
            "id": customer_id, "full_name": "Ada", "email": "ada@example.com",
            "created_at": now, "updated_at": now,
        }],
        "products": [{
            "id": product_id, "sku": "A-1", "name": "Book", "category": "books",
            "price": Decimal("12.00"), "cost": Decimal("4.00"), "is_active": True, "updated_at": now,
        }],
        "orders": [{
            "id": order_id, "customer_id": customer_id, "status": "delivered",
            "subtotal": Decimal("20.00"), "tax_amount": Decimal("2.00"),
            "shipping_amount": Decimal("0.00"), "total_amount": Decimal("22.00"),
            "ordered_at": now, "updated_at": now,
        }],
        "order_items": [{
            "id": item_id, "order_id": order_id, "product_id": product_id,
            "quantity": 2, "unit_price": Decimal("10.00"), "line_total": Decimal("20.00"),
            "updated_at": now,
        }],
        "payments": [
            {"id": uuid4(), "order_id": order_id, "amount": Decimal("11.00"), "method": "card", "status": "captured", "paid_at": now},
            {"id": uuid4(), "order_id": order_id, "amount": Decimal("11.00"), "method": "card", "status": "captured", "paid_at": now},
        ],
        "inventory": [{
            "id": uuid4(), "product_id": product_id, "warehouse_code": "wh-east",
            "quantity_on_hand": 20, "quantity_reserved": 3, "updated_at": now,
        }],
        "shipments": [{
            "id": uuid4(), "order_id": order_id, "status": "delivered", "carrier": "UPS",
            "shipped_at": now - timedelta(days=1), "delivered_at": now,
        }],
        "returns": [{
            "id": uuid4(), "order_item_id": item_id, "quantity": 1, "reason": "Changed mind",
            "status": "requested", "refund_amount": Decimal("10.00"), "requested_at": now,
        }],
    }
    cancelled_order = {
        **silver["orders"][0],
        "id": uuid4(),
        "status": "cancelled",
        "total_amount": Decimal("99.00"),
    }
    silver["orders"].append(cancelled_order)
    gold = build_gold(silver)
    assert len(gold["fact_orders"]) == 2
    assert gold["fact_orders"][0]["total_amount"] == Decimal("22.00")
    assert gold["mart_daily_sales"][0]["gross_revenue"] == Decimal("22.00")
    assert gold["mart_monthly_revenue"][0]["gross_revenue"] == Decimal("22.00")
    assert gold["mart_customer_purchasing"][0]["lifetime_revenue"] == Decimal("22.00")
    assert gold["mart_product_performance"][0]["item_revenue"] == Decimal("20.00")
    assert gold["fact_payments"][0]["amount"] == Decimal("11.00")
    assert gold["mart_inventory_summary"][0]["available_quantity"] == 17
    assert gold["fact_returns"][0]["refund_amount"] == Decimal("10.00")


def test_gold_publisher_upserts_snapshot_rows_idempotently() -> None:
    from sqlalchemy import create_engine, event, text

    engine = create_engine("sqlite://")

    @event.listens_for(engine, "connect")
    def attach_warehouse(connection: Any, _: Any) -> None:
        connection.execute("ATTACH DATABASE ':memory:' AS warehouse")

    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE warehouse.mart_payment_status "
            "(status TEXT PRIMARY KEY, payment_count INTEGER NOT NULL, amount NUMERIC NOT NULL)"
        )
    publisher = WarehousePublisher(engine)
    with engine.begin() as connection:
        publisher._upsert_rows(
            connection,
            "mart_payment_status",
            [{"status": "captured", "payment_count": 2, "amount": 12.5}],
        )
        publisher._upsert_rows(
            connection,
            "mart_payment_status",
            [{"status": "captured", "payment_count": 3, "amount": 15.0}],
        )
    with engine.connect() as connection:
        row = connection.execute(
            text("SELECT payment_count, amount FROM warehouse.mart_payment_status WHERE status = 'captured'")
        ).one()
    assert row.payment_count == 3
    assert Decimal(str(row.amount)) == Decimal(15)
    engine.dispose()
