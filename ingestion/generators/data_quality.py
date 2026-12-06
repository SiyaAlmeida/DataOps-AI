"""Create isolated synthetic batches with intentional data quality failures."""

from collections.abc import Mapping
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4


def generate_corrupted_batches(
    customer: Mapping[str, Any],
    order: Mapping[str, Any],
    payment: Mapping[str, Any],
) -> dict[str, dict[str, Any]]:
    """Build one separate test batch for each required failure category."""
    missing_value = deepcopy(dict(customer))
    missing_value["email"] = None

    duplicate = deepcopy(dict(customer))
    invalid_email = deepcopy(dict(customer))
    invalid_email["email"] = "not-an-email"

    negative_amount = deepcopy(dict(payment))
    negative_amount["amount"] = "-19.95"

    invalid_status = deepcopy(dict(order))
    invalid_status["status"] = "teleported"

    missing_foreign_key = deepcopy(dict(order))
    missing_foreign_key["customer_id"] = str(uuid4())

    unexpected_column = deepcopy(dict(customer))
    unexpected_column["unmodeled_customer_segment"] = "gold"

    changed_type = deepcopy(dict(payment))
    changed_type["amount"] = "amount-in-words"

    late_arriving = deepcopy(dict(order))
    old_event_time = datetime.now(UTC) - timedelta(days=3650)
    late_arriving["ordered_at"] = old_event_time
    late_arriving["created_at"] = old_event_time

    entries: list[tuple[str, str, list[dict[str, Any]]]] = [
        ("missing_values", "customers", [missing_value]),
        ("duplicate_records", "customers", [duplicate, deepcopy(duplicate)]),
        ("invalid_emails", "customers", [invalid_email]),
        ("negative_amounts", "payments", [negative_amount]),
        ("invalid_statuses", "orders", [invalid_status]),
        ("missing_foreign_keys", "orders", [missing_foreign_key]),
        ("unexpected_columns", "customers", [unexpected_column]),
        ("changed_data_types", "payments", [changed_type]),
        ("late_arriving_records", "orders", [late_arriving]),
    ]
    return {
        name: {
            "issue": name,
            "table": table,
            "records": records,
        }
        for name, table, records in entries
    }
