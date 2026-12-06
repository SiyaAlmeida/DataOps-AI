"""Dispatch configured rules to their focused implementations."""

from collections.abc import Mapping, Sequence
from typing import Any

from data_quality.engine.models import QualityResult, build_result
from data_quality.rules import (
    business_rules,
    completeness,
    consistency,
    uniqueness,
    validity,
)


def execute_rule(
    rule: dict[str, Any],
    records: Sequence[Mapping[str, Any]],
    related_records: Mapping[str, Sequence[Mapping[str, Any]]],
) -> QualityResult:
    kind = rule["type"]
    if kind == "not_null":
        checked, failures, metrics = completeness.not_null(rule, records)
    elif kind == "unique":
        checked, failures, metrics = uniqueness.unique(rule, records)
    elif kind in {
        "email",
        "phone",
        "nonnegative",
        "positive",
        "accepted_values",
        "timestamp_order",
        "conditional_required",
    }:
        checked, failures, metrics = validity.evaluate(rule, records)
    elif kind == "foreign_key":
        checked, failures, metrics = consistency.foreign_key(
            rule, records, related_records.get(rule["reference_dataset"], [])
        )
    elif kind == "timestamp_consistency":
        checked, failures, metrics = consistency.timestamp_consistency(
            rule, records, related_records
        )
    elif kind == "order_components":
        checked, failures, metrics = business_rules.order_components(rule, records)
    elif kind == "order_pricing":
        checked, failures, metrics = business_rules.order_pricing(rule, records)
    elif kind == "order_items_subtotal":
        checked, failures, metrics = business_rules.order_items_subtotal(
            rule, records, related_records.get(rule["related_dataset"], [])
        )
    elif kind == "order_item_total":
        checked, failures, metrics = business_rules.order_item_total(rule, records)
    elif kind == "inventory_capacity":
        checked, failures, metrics = business_rules.inventory_capacity(rule, records)
    elif kind == "payment_date":
        checked, failures, metrics = business_rules.payment_date(rule, records)
    elif kind == "return_consistency":
        checked, failures, metrics = business_rules.return_consistency(
            rule, records, related_records.get("order_items", [])
        )
    else:
        raise ValueError(f"Unknown quality rule type: {kind!r}.")
    return build_result(rule, checked, failures, metrics)
