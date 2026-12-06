"""Primary and business-key uniqueness rules."""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

from data_quality.utils.quality_helpers import stable_key, unwrap_record


def unique(
    rule: Mapping[str, Any], records: Sequence[Mapping[str, Any]]
) -> tuple[int, list[dict[str, Any]], dict[str, Any]]:
    columns = tuple(rule.get("columns") or [rule["column"]])
    groups: dict[tuple[Any, ...], list[int]] = defaultdict(list)
    for index, envelope in enumerate(records):
        groups[stable_key(unwrap_record(envelope), columns)].append(index)
    failures = [
        {
            "rows": [index + 1 for index in indexes],
            "key": [str(value) for value in key],
            "reason": "duplicate key",
        }
        for key, indexes in groups.items()
        if any(value is not None for value in key) and len(indexes) > 1
    ]
    failed_rows = sum(len(item["rows"]) - 1 for item in failures)
    return (
        len(records),
        failures[:10],
        {
            "columns": list(columns),
            "duplicate_groups": len(failures),
            "duplicate_rows": failed_rows,
            "failed_records": failed_rows,
        },
    )
