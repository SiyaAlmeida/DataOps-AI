"""Unit tests for clean and intentionally corrupted synthetic data generation."""

from ingestion.generators.data_quality import generate_corrupted_batches
from ingestion.generators.ecommerce import EcommerceDataGenerator, GenerationConfig


def test_initial_dataset_has_related_rows_and_consistent_totals() -> None:
    dataset = EcommerceDataGenerator(seed=17).generate_initial(
        GenerationConfig(customers=4, products=6, orders=8, max_items_per_order=3)
    )
    customer_ids = {row["id"] for row in dataset["customers"]}
    product_ids = {row["id"] for row in dataset["products"]}
    order_ids = {row["id"] for row in dataset["orders"]}
    item_ids = {row["id"] for row in dataset["order_items"]}

    assert len(customer_ids) == 4
    assert len(product_ids) == 6
    assert len(order_ids) == 8
    assert all(row["customer_id"] in customer_ids for row in dataset["orders"])
    assert all(row["order_id"] in order_ids and row["product_id"] in product_ids for row in dataset["order_items"])
    assert all(row["order_id"] in order_ids for row in dataset["payments"] + dataset["shipments"])
    assert all(row["order_item_id"] in item_ids for row in dataset["returns"])
    assert all(
        row["total_amount"] == row["subtotal"] + row["tax_amount"] + row["shipping_amount"]
        for row in dataset["orders"]
    )
    assert all(
        row["shipped_at"] <= row["updated_at"]
        and (row["delivered_at"] is None or row["delivered_at"] <= row["updated_at"])
        for row in dataset["shipments"]
    )


def test_incremental_generation_uses_existing_dimensions_and_has_new_orders() -> None:
    generator = EcommerceDataGenerator(seed=31)
    initial = generator.generate_initial(
        GenerationConfig(customers=2, products=3, orders=1, max_items_per_order=2)
    )
    incremental = generator.generate_incremental(
        [row["id"] for row in initial["customers"]],
        initial["products"],
        order_count=2,
        max_items_per_order=2,
    )
    assert incremental["customers"] == []
    assert incremental["products"] == []
    assert len(incremental["orders"]) == 2
    assert all(row["customer_id"] in {c["id"] for c in initial["customers"]} for row in incremental["orders"])
    assert all((incremental["orders"][0]["ordered_at"] - row["ordered_at"]).total_seconds() < 3600 for row in incremental["orders"])


def test_updates_preserve_ids_and_corrupt_batches_are_separate() -> None:
    clean = EcommerceDataGenerator(seed=51).generate_initial(
        GenerationConfig(customers=1, products=2, orders=1, max_items_per_order=1)
    )
    updates = EcommerceDataGenerator(seed=52).generate_updates(
        clean["customers"], clean["products"], count=1
    )
    assert updates["customers"][0]["id"] == clean["customers"][0]["id"]
    assert updates["products"][0]["id"] in {row["id"] for row in clean["products"]}
    assert updates["products"][0]["price"] > clean["products"][
        next(index for index, row in enumerate(clean["products"]) if row["id"] == updates["products"][0]["id"])
    ]["price"]
    batches = generate_corrupted_batches(clean["customers"][0], clean["orders"][0], clean["payments"][0])
    assert len(batches) == 9
    assert batches["unexpected_columns"]["records"][0].get("unmodeled_customer_segment") == "gold"
    assert batches["changed_data_types"]["records"][0]["amount"] == "amount-in-words"
    assert batches["missing_values"]["records"][0]["email"] is None
    assert len(batches["duplicate_records"]["records"]) == 2
    assert "@" not in batches["invalid_emails"]["records"][0]["email"]
    assert batches["negative_amounts"]["records"][0]["amount"] == "-19.95"
    assert batches["invalid_statuses"]["records"][0]["status"] == "teleported"
    assert batches["missing_foreign_keys"]["records"][0]["customer_id"] != str(clean["customers"][0]["id"])
    assert batches["late_arriving_records"]["records"][0]["ordered_at"].year < 2020
