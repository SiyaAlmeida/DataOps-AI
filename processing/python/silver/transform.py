"""Reusable Silver-layer normalization, validation, deduplication, and FK checks."""

import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any

from ingestion.config.source_config import DatasetSpec
from ingestion.validation.record_validator import RecordValidationError, validate_record

FOREIGN_KEYS = {
    "orders": {"customer_id": ("customers", "id")},
    "order_items": {"order_id": ("orders", "id"), "product_id": ("products", "id")},
    "payments": {"order_id": ("orders", "id")},
    "inventory": {"product_id": ("products", "id")},
    "shipments": {"order_id": ("orders", "id")},
    "returns": {"order_item_id": ("order_items", "id")},
}


def standardize_columns(record: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize external column labels to stable snake_case."""
    normalized: dict[str, Any] = {}
    for name, value in record.items():
        column = re.sub(r"[^a-zA-Z0-9]+", "_", str(name).strip()).strip("_").lower()
        if not column:
            raise RecordValidationError(f"Column name {name!r} becomes empty after standardization.")
        if column in normalized:
            raise RecordValidationError(f"Column collision after standardization: {column!r}.")
        normalized[column] = value
    return normalized


def clean_record(record: Mapping[str, Any], spec: DatasetSpec) -> dict[str, Any]:
    """Normalize fields and categories, then coerce values using ingestion contracts."""
    standardized = standardize_columns(record)
    for field in ("status", "method", "category", "warehouse_code"):
        value = standardized.get(field)
        if isinstance(value, str):
            standardized[field] = re.sub(r"\s+", "_", value.strip().lower())
    clean = validate_record(standardized, spec)
    _validate_business_rules(clean, spec)
    return clean


def _validate_business_rules(record: dict[str, Any], spec: DatasetSpec) -> None:
    email = record.get("email")
    if email is not None and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        raise RecordValidationError("Invalid email address.")
    status_values = {
        "orders": {"pending", "processing", "shipped", "delivered", "cancelled"},
        "payments": {"authorized", "captured", "failed", "refunded"},
        "shipments": {"label_created", "in_transit", "delivered", "exception"},
        "returns": {"requested", "approved", "rejected", "received", "refunded"},
    }
    if spec.name in status_values and record.get("status") not in status_values[spec.name]:
        raise RecordValidationError(f"Invalid {spec.name} status {record.get('status')!r}.")
    for field, value in record.items():
        if isinstance(value, Decimal) and field in {
            "price", "cost", "amount", "subtotal", "tax_amount", "shipping_amount",
            "total_amount", "unit_price", "line_total", "refund_amount",
        } and value < 0:
            raise RecordValidationError(f"Negative amount is not allowed in {field!r}.")
    for field in ("quantity", "quantity_on_hand", "quantity_reserved"):
        if field in record and record[field] < 0:
            raise RecordValidationError(f"Negative quantity is not allowed in {field!r}.")
    if "quantity_on_hand" in record and record.get("quantity_reserved", 0) > record["quantity_on_hand"]:
        raise RecordValidationError("Reserved inventory exceeds quantity on hand.")


def transform_batch(
    records: Sequence[Mapping[str, Any]],
    spec: DatasetSpec,
    reference_keys: Mapping[str, set[str]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return valid deduplicated Silver records and explicit rejects."""
    references = reference_keys or {}
    valid: dict[tuple[Any, ...], tuple[dict[str, Any], dict[str, Any], str]] = {}
    rejected: list[dict[str, Any]] = []
    for index, envelope in enumerate(records):
        source_record = envelope.get("_raw", envelope)
        metadata = envelope.get("_metadata", {})
        locator = metadata.get("source_locator", f"record:{index + 1}")
        source_rejection = metadata.get("source_rejection_reason")
        if source_rejection:
            rejected.append(
                {
                    "_raw": dict(source_record) if isinstance(source_record, Mapping) else {"value": source_record},
                    "_metadata": {"source_locator": locator, "rejection_reason": source_rejection},
                }
            )
            continue
        try:
            clean = clean_record(source_record, spec)
            for fk_column, (target_dataset, _) in FOREIGN_KEYS.get(spec.name, {}).items():
                target_key = str(clean[fk_column])
                if target_key not in references.get(target_dataset, set()):
                    raise RecordValidationError(
                        f"Foreign key {fk_column!r} references missing {target_dataset} key {target_key!r}."
                    )
            key = tuple(clean[column] for column in spec.primary_key)
            previous = valid.get(key)
            if previous is None:
                valid[key] = (clean, dict(source_record), locator)
                continue
            previous_time = previous[0].get(spec.watermark_column or "")
            current_time = clean.get(spec.watermark_column or "")
            if isinstance(previous_time, datetime) and isinstance(current_time, datetime) and current_time > previous_time:
                rejected.append({
                    "_raw": previous[1],
                    "_metadata": {
                        "source_locator": previous[2],
                        "rejection_reason": "Duplicate primary key superseded by a newer record.",
                    },
                })
                valid[key] = (clean, dict(source_record), locator)
            else:
                rejected.append({
                    "_raw": dict(source_record),
                    "_metadata": {
                        "source_locator": locator,
                        "rejection_reason": "Duplicate primary key; retained the latest record.",
                    },
                })
        except (RecordValidationError, ValueError, TypeError) as exc:
            rejected.append(
                {
                    "_raw": dict(source_record) if isinstance(source_record, Mapping) else {"value": source_record},
                    "_metadata": {"source_locator": locator, "rejection_reason": str(exc)},
                }
            )
    unique_keys = spec.unique_keys or (spec.primary_key,)
    ordered = sorted(
        valid.values(),
        key=lambda candidate: (
            candidate[0].get(spec.watermark_column or "") or datetime.min,
            tuple(str(candidate[0][column]) for column in spec.primary_key),
        ),
        reverse=True,
    )
    kept: list[tuple[dict[str, Any], dict[str, Any], str]] = []
    seen_unique: set[tuple[tuple[str, ...], tuple[Any, ...]]] = set()
    for candidate in ordered:
        row, raw, locator = candidate
        collision = next(
            (
                unique_key
                for unique_key in unique_keys
                if (unique_key, tuple(row[column] for column in unique_key)) in seen_unique
            ),
            None,
        )
        if collision:
            rejected.append(
                {
                    "_raw": raw,
                    "_metadata": {
                        "source_locator": locator,
                        "rejection_reason": f"Duplicate business key {collision!r}; retained the latest record.",
                    },
                }
            )
            continue
        kept.append(candidate)
        for unique_key in unique_keys:
            seen_unique.add((unique_key, tuple(row[column] for column in unique_key)))
    return [candidate[0] for candidate in kept], rejected
