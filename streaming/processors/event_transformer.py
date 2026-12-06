"""Map Debezium events to the shared CDC current-state representation."""

import json
from typing import Any


def canonical_record_key(primary_key: dict[str, Any]) -> str:
    if not primary_key:
        raise ValueError("A CDC current-state record requires a primary key.")
    return json.dumps(primary_key, sort_keys=True, separators=(",", ":"), default=str)


def current_state_change(event: dict[str, Any]) -> dict[str, Any] | None:
    operation = event["operation"]
    if operation == "tombstone":
        return None
    if operation == "delete":
        row = event.get("before") or {}
        return {"row_data": row, "is_deleted": True}
    if operation in {"insert", "update", "snapshot"}:
        row = event.get("after")
        if row is None:
            raise ValueError(f"{operation} event must contain an after state.")
        return {"row_data": row, "is_deleted": False}
    return None
