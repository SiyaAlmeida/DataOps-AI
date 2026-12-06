"""Focused tests for configured quality rules and observability metrics."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from data_quality.engine.models import build_result
from data_quality.engine.observability import observe
from data_quality.engine.rule_executor import execute_rule


def test_missing_required_values_are_counted() -> None:
    result = execute_rule(
        {
            "id": "customers.email.required",
            "name": "email required",
            "type": "not_null",
            "column": "email",
            "severity": "high",
        },
        [{"email": "valid@example.test"}, {"email": None}, {}],
        {},
    )

    assert result.records_evaluated == 3
    assert result.records_failed == 2
    assert result.failure_percentage == pytest.approx(100 * 2 / 3)
    assert result.status == "failed"


def test_duplicate_business_keys_count_duplicate_rows() -> None:
    result = execute_rule(
        {
            "id": "items.order_product.unique",
            "name": "unique business key",
            "type": "unique",
            "columns": ["order_id", "product_id"],
            "severity": "high",
        },
        [
            {"order_id": "o1", "product_id": "p1"},
            {"order_id": "o1", "product_id": "p1"},
            {"order_id": "o2", "product_id": "p1"},
        ],
        {},
    )

    assert result.records_failed == 1
    assert result.metrics["duplicate_groups"] == 1


def test_validity_and_foreign_key_rules_find_corruption() -> None:
    email = execute_rule(
        {
            "id": "customers.email.format",
            "name": "valid email",
            "type": "email",
            "column": "email",
            "severity": "high",
        },
        [{"email": "valid@example.test"}, {"email": "bad-address"}],
        {},
    )
    reference = execute_rule(
        {
            "id": "orders.customer.exists",
            "name": "customer exists",
            "type": "foreign_key",
            "column": "customer_id",
            "reference_dataset": "customers",
            "severity": "critical",
        },
        [{"customer_id": "known"}, {"customer_id": "missing"}],
        {"customers": [{"id": "known"}]},
    )

    assert (email.records_failed, email.status) == (1, "failed")
    assert (reference.records_failed, reference.status) == (1, "failed")


def test_order_pricing_business_rule_matches_generator_contract() -> None:
    rule = {
        "id": "orders.pricing",
        "name": "tax and shipping",
        "type": "order_pricing",
        "tax_rate": "0.08",
        "free_shipping_minimum": "100.00",
        "standard_shipping": "7.99",
        "severity": "high",
    }
    valid = {
        "subtotal": Decimal("50.00"),
        "tax_amount": Decimal("4.00"),
        "shipping_amount": Decimal("7.99"),
    }
    invalid = {
        "subtotal": Decimal("50.00"),
        "tax_amount": Decimal("5.00"),
        "shipping_amount": Decimal("0.00"),
    }

    result = execute_rule(rule, [valid, invalid], {})

    assert result.records_failed == 1
    assert result.sample_failures[0]["expected_tax"] == "4.00"


def test_order_subtotal_reconciles_to_items() -> None:
    result = execute_rule(
        {
            "id": "orders.items.subtotal",
            "name": "item totals",
            "type": "order_items_subtotal",
            "related_dataset": "order_items",
            "tolerance": "0.01",
            "severity": "high",
        },
        [{"id": "o1", "subtotal": "10.00"}, {"id": "o2", "subtotal": "20.00"}],
        {"order_items": [{"order_id": "o1", "line_total": "10.00"}]},
    )

    assert result.records_failed == 1
    assert result.sample_failures[0]["reason"] == "order has no item rows"


def test_conditional_required_and_return_consistency_rules() -> None:
    delivered = execute_rule(
        {
            "id": "shipments.delivered.timestamp",
            "name": "Delivered shipment timestamp",
            "type": "conditional_required",
            "column": "delivered_at",
            "when_column": "status",
            "when_value": "delivered",
            "severity": "high",
        },
        [
            {"status": "delivered", "delivered_at": None},
            {"status": "in_transit", "delivered_at": None},
        ],
        {},
    )
    returns = execute_rule(
        {
            "id": "returns.item.consistency",
            "name": "Return matches order item",
            "type": "return_consistency",
            "related_dataset": "order_items",
            "tolerance": "0.01",
            "severity": "high",
        },
        [
            {
                "id": "r1",
                "order_item_id": "i1",
                "quantity": 3,
                "refund_amount": "12.00",
            },
            {
                "id": "r2",
                "order_item_id": "i1",
                "quantity": 1,
                "refund_amount": "4.00",
            },
        ],
        {
            "order_items": [
                {"id": "i1", "quantity": 2, "unit_price": "4.00"},
            ]
        },
    )

    assert delivered.records_failed == 1
    assert returns.records_failed == 1
    assert returns.sample_failures[0]["return_id"] == "r1"


def test_threshold_distinguishes_warning_from_failure() -> None:
    rule = {
        "id": "volume",
        "name": "volume",
        "type": "not_null",
        "column": "value",
        "severity": "medium",
        "warning_threshold_pct": 20,
        "failure_threshold_pct": 60,
    }

    warning = build_result(rule, 4, [{"row": 1}, {"row": 2}], {})
    failure = build_result(rule, 4, [{"row": 1}, {"row": 2}, {"row": 3}], {})

    assert warning.status == "warning"
    assert failure.status == "failed"


def test_observability_detects_schema_freshness_and_volume_changes(monkeypatch) -> None:
    monkeypatch.setenv("QUALITY_FRESHNESS_MAX_AGE_SECONDS", "60")
    monkeypatch.setenv("QUALITY_VOLUME_WARNING_PCT", "20")
    monkeypatch.setenv("QUALITY_VOLUME_FAILURE_PCT", "50")
    stale = datetime.now(UTC) - timedelta(hours=1)
    records = [
        {"_raw": {"id": "1", "updated_at": stale}},
        {"_raw": {"id": "2", "updated_at": stale, "new_column": "value"}},
    ]

    results, observations, schema = observe(
        "customers",
        "silver",
        records,
        {"id": "string", "updated_at": "timestamp", "old_column": "string"},
        10,
    )
    statuses = {result.rule_type: result.status for result in results}

    assert statuses["freshness"] == "failed"
    assert statuses["volume_change"] == "failed"
    assert statuses["schema_change"] == "warning"
    assert schema["new_column"] == "string"
    assert any(item["metric_name"] == "schema.change" for item in observations)


def test_first_schema_and_volume_snapshots_are_not_reported_as_changes(
    monkeypatch,
) -> None:
    monkeypatch.delenv("QUALITY_SCHEMA_CHANGE_BLOCKING", raising=False)
    results, _, _ = observe("products", "bronze", [{"_raw": {"sku": "A"}}], None, None)

    statuses = {result.rule_type: result.status for result in results}
    assert statuses["schema_change"] == "passed"
    assert statuses["volume_change"] == "passed"
    assert statuses["freshness"] == "failed"


def test_nonempty_schema_is_compared_to_an_empty_baseline() -> None:
    results, _, schema = observe(
        "products",
        "silver",
        [{"_raw": {"sku": "A"}}],
        {},
        None,
    )

    schema_result = next(
        result for result in results if result.rule_type == "schema_change"
    )
    assert schema_result.status == "warning"
    assert schema_result.metrics["changes"]["added"] == ["sku"]
    assert schema == {"sku": "string"}
