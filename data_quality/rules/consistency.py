"""Cross-dataset referential and timestamp consistency rules."""

from collections.abc import Mapping, Sequence
from typing import Any

from data_quality.utils.quality_helpers import parse_timestamp, unwrap_record


def foreign_key(
    rule: Mapping[str, Any],
    records: Sequence[Mapping[str, Any]],
    related: Sequence[Mapping[str, Any]],
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    reference_column = str(rule.get("reference_column", "id"))
    reference_keys = {str(unwrap_record(row).get(reference_column)) for row in related}
    column = str(rule["column"])
    failures = []
    for index, envelope in enumerate(records):
        record = unwrap_record(envelope)
        value = record.get(column)
        if value is not None and str(value) not in reference_keys:
            failures.append(
                {
                    "row": index + 1,
                    "column": column,
                    "value": str(value),
                    "reason": f"missing reference in {rule['reference_dataset']}",
                }
            )
    return (
        len(records),
        failures,
        {
            "reference_dataset": rule["reference_dataset"],
            "reference_rows": len(related),
        },
    )


def timestamp_consistency(
    rule: Mapping[str, Any],
    records: Sequence[Mapping[str, Any]],
    related: Mapping[str, Sequence[Mapping[str, Any]]],
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    failures = []
    relation_name = rule.get("related_dataset")
    relation_map = {}
    if relation_name:
        related_rows = [unwrap_record(row) for row in related.get(relation_name, [])]
        relation_map = {str(row.get(rule["related_key"])): row for row in related_rows}
    for index, envelope in enumerate(records):
        record = unwrap_record(envelope)
        source = record
        if relation_name:
            parent = relation_map.get(str(record.get(rule["foreign_key"])))
            if parent is None:
                continue
            source = parent
        left = parse_timestamp(source.get(rule["earlier"]))
        right = parse_timestamp(record.get(rule["later"]))
        if left is not None and right is not None and left > right:
            failures.append(
                {
                    "row": index + 1,
                    "reason": f"{rule['earlier']} is after {rule['later']}",
                }
            )
    return len(records), failures, {"related_dataset": relation_name}
