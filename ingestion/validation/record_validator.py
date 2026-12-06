"""Validate and coerce incoming source records against target mappings."""

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from ingestion.config.source_config import DatasetSpec


class RecordValidationError(ValueError):
    """A record-level validation failure suitable for quarantine."""


def validate_record(record: dict[str, Any], spec: DatasetSpec) -> dict[str, Any]:
    """Reject unknown/missing fields and convert supported scalar types."""
    unexpected = set(record).difference(spec.fields)
    if unexpected:
        raise RecordValidationError(f"Unexpected fields: {', '.join(sorted(unexpected))}")
    missing = spec.required.difference(record)
    if missing:
        raise RecordValidationError(f"Missing required fields: {', '.join(sorted(missing))}")
    converted: dict[str, Any] = {}
    for field, value in record.items():
        expected = spec.fields[field]
        if value is None or value == "":
            if field in spec.required:
                raise RecordValidationError(f"Required field {field!r} is empty.")
            converted[field] = None
            continue
        try:
            converted[field] = _convert(value, expected)
        except (ValueError, TypeError, InvalidOperation) as exc:
            raise RecordValidationError(f"Invalid {field!r} value {value!r}: expected {expected}.") from exc
    return converted


def _convert(value: Any, expected: Any) -> Any:
    if expected is UUID:
        return value if isinstance(value, UUID) else UUID(str(value))
    if expected is Decimal:
        return Decimal(str(value))
    if expected == "datetime":
        if isinstance(value, datetime):
            return value.replace(tzinfo=UTC) if value.tzinfo is None else value
        normalized = str(value).replace("Z", "+00:00")
        parsed = datetime.fromisoformat(normalized)
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed
    if expected is bool:
        if isinstance(value, bool):
            return value
        if str(value).lower() in {"true", "1", "yes"}:
            return True
        if str(value).lower() in {"false", "0", "no"}:
            return False
        raise ValueError("not a boolean")
    if expected is int:
        if isinstance(value, bool):
            raise ValueError("boolean is not an integer")
        return int(value)
    if expected is str:
        return str(value)
    return expected(value)
