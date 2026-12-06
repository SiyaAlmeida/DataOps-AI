"""Completeness rules."""

from collections.abc import Mapping, Sequence
from typing import Any

from data_quality.utils.quality_helpers import unwrap_record


def not_null(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    column = str(rule["column"])
    failures = []
    for index, envelope in enumerate(records):
        record = unwrap_record(envelope)
        if record.get(column) is None or record.get(column) == "":
            failures.append(
                {
                    "row": index + 1,
                    "column": column,
                    "reason": "required value is missing",
                }
            )
    return len(records), failures, {"column": column}
