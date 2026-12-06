"""Composite watermark selection and lookback support."""

from datetime import datetime, timedelta
from typing import Any


def cursor_from_record(record: dict[str, Any], column: str, tie_breaker: str) -> dict[str, Any]:
    """Create a stable ordering cursor from configured columns."""
    value = record[column]
    return {"value": value.isoformat() if isinstance(value, datetime) else str(value), "key": str(record[tie_breaker])}


def cursor_order(cursor: dict[str, Any], value_column_type: type = datetime) -> tuple[Any, str]:
    value: Any = cursor["value"]
    if value_column_type is datetime:
        value = datetime.fromisoformat(str(value))
    return value, str(cursor["key"])


def apply_lookback(cursor: dict[str, Any] | None, seconds: int) -> dict[str, Any] | None:
    """Move a timestamp cursor backwards for overlap-safe late updates."""
    if cursor is None or seconds <= 0:
        return cursor
    value = datetime.fromisoformat(str(cursor["value"]))
    return {"value": (value - timedelta(seconds=seconds)).isoformat(), "key": "", "inclusive": True}
