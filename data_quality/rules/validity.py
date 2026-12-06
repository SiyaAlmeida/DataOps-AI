"""Format, range, enum, and timestamp validity rules."""

import re
from collections.abc import Mapping, Sequence
from typing import Any

from data_quality.utils.quality_helpers import (
    as_decimal,
    parse_timestamp,
    unwrap_record,
)

EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def evaluate(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    rule_type = rule["type"]
    failures = []
    for index, envelope in enumerate(records):
        record = unwrap_record(envelope)
        reason = None
        if rule_type == "email":
            value = record.get(rule["column"])
            if value not in (None, "") and not EMAIL_PATTERN.fullmatch(str(value)):
                reason = "invalid email format"
        elif rule_type == "phone":
            value = record.get(rule["column"])
            if value not in (None, ""):
                digits = re.sub(r"\D", "", str(value))
                if (
                    not int(rule.get("min_digits", 7))
                    <= len(digits)
                    <= int(rule.get("max_digits", 20))
                ):
                    reason = "invalid phone digit count"
        elif rule_type == "nonnegative":
            value = as_decimal(record.get(rule["column"]))
            if value is None or value < 0:
                reason = "value must be a nonnegative number"
        elif rule_type == "positive":
            value = as_decimal(record.get(rule["column"]))
            if value is None or value <= 0:
                reason = "value must be greater than zero"
        elif rule_type == "accepted_values":
            value = record.get(rule["column"])
            if value not in rule["values"]:
                reason = f"value is not in the configured set {rule['values']}"
        elif rule_type == "conditional_required":
            if record.get(rule["when_column"]) == rule["when_value"] and record.get(
                rule["column"]
            ) in (None, ""):
                reason = (
                    f"{rule['column']} is required when "
                    f"{rule['when_column']} is {rule['when_value']}"
                )
        elif rule_type == "timestamp_order":
            earlier = parse_timestamp(record.get(rule["earlier"]))
            later = parse_timestamp(record.get(rule["later"]))
            if earlier is None or later is None:
                if rule.get("require_both", True):
                    reason = "timestamp value is missing or invalid"
            elif earlier > later:
                reason = f"{rule['earlier']} is after {rule['later']}"
        if reason:
            failures.append(
                {
                    "row": index + 1,
                    "reason": reason,
                    "values": _sample(record, rule),
                }
            )
    return len(records), failures, {"rule_type": rule_type}


def _sample(record: Mapping[str, Any], rule: Mapping[str, Any]) -> dict[str, Any]:
    if rule["type"] in {"email", "phone"}:
        return {
            "column": rule["column"],
            "value_present": record.get(rule["column"]) not in (None, ""),
        }
    columns = [rule.get("column"), rule.get("earlier"), rule.get("later")]
    return {column: str(record.get(column)) for column in columns if column}
