"""Normalize Debezium JSON envelopes while retaining their original payloads."""

import base64
import hashlib
import json
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from ingestion.config.source_config import DATASETS


def parse_event(
    topic: str,
    partition: int,
    offset: int,
    key: bytes | str | Mapping[str, Any] | None,
    value: bytes | str | Mapping[str, Any] | None,
    timestamp_ms: int | None = None,
) -> dict[str, Any]:
    dataset = _dataset_from_topic(topic)
    key_value = _decode_json(key, "key", allow_null=True)
    raw_value = _decode_json(value, "value", allow_null=True)
    event_id = hashlib.sha256(f"{topic}:{partition}:{offset}".encode()).hexdigest()
    source_timestamp = _timestamp(timestamp_ms)

    if raw_value is None:
        return {
            "event_id": event_id,
            "dataset": dataset,
            "operation": "tombstone",
            "source": {},
            "primary_key": _key_fields(key_value),
            "before": None,
            "after": None,
            "event_timestamp": source_timestamp,
            "source_timestamp_ms": timestamp_ms or 0,
            "source_position": 0,
            "raw_event": None,
            "raw_key": key_value,
            "topic": topic,
            "partition": partition,
            "offset": offset,
        }

    if not isinstance(raw_value, Mapping):
        raise TypeError("Debezium event value must be a JSON object or null.")
    envelope = raw_value.get("payload", raw_value)
    if not isinstance(envelope, Mapping):
        raise TypeError("Debezium payload must be a JSON object.")
    operation_code = envelope.get("op")
    operations = {"c": "insert", "u": "update", "d": "delete", "r": "snapshot"}
    if operation_code not in operations:
        raise ValueError(
            f"Unsupported or missing Debezium operation: {operation_code!r}."
        )
    before = envelope.get("before")
    after = envelope.get("after")
    if before is not None and not isinstance(before, Mapping):
        raise ValueError("Debezium before state must be an object or null.")
    if after is not None and not isinstance(after, Mapping):
        raise ValueError("Debezium after state must be an object or null.")
    operation = operations[operation_code]
    if operation in {"insert", "update", "snapshot"} and after is None:
        raise ValueError(
            f"Debezium {operation_code!r} event is missing its after state."
        )
    primary_key = _primary_key(dataset, after, before, key_value)
    if not primary_key:
        raise ValueError("Debezium event does not contain its primary key.")
    source = envelope.get("source") or {}
    if not isinstance(source, Mapping):
        raise TypeError("Debezium source metadata must be an object.")
    source_table = source.get("table")
    if source_table is not None and source_table != dataset:
        raise ValueError(
            f"Debezium source table {source_table!r} does not match topic {topic!r}."
        )
    event_ms = envelope.get("ts_ms") or source.get("ts_ms") or timestamp_ms
    source_ms = source.get("ts_ms") or event_ms
    event_timestamp = _timestamp(event_ms)
    return {
        "event_id": event_id,
        "dataset": dataset,
        "operation": operation,
        "source": dict(source),
        "primary_key": primary_key,
        "before": dict(before) if before is not None else None,
        "after": dict(after) if after is not None else None,
        "event_timestamp": event_timestamp,
        "source_timestamp_ms": int(source_ms or 0),
        "source_position": _source_position(source.get("lsn")),
        "raw_event": raw_value,
        "raw_key": key_value,
        "topic": topic,
        "partition": partition,
        "offset": offset,
    }


def malformed_event(
    topic: str,
    partition: int,
    offset: int,
    key: bytes | str | Mapping[str, Any] | None,
    value: bytes | str | Mapping[str, Any] | None,
    error: Exception,
    timestamp_ms: int | None = None,
) -> dict[str, Any]:
    try:
        key_value = _decode_json(key, "key", allow_null=True)
    except ValueError:
        key_value = None
    return {
        "event_id": hashlib.sha256(
            f"{topic}:{partition}:{offset}".encode()
        ).hexdigest(),
        "dataset": _dataset_from_topic(topic, allow_unknown=True),
        "operation": "malformed",
        "source": {},
        "primary_key": _key_fields(key_value),
        "before": None,
        "after": None,
        "event_timestamp": _timestamp(timestamp_ms),
        "source_timestamp_ms": timestamp_ms or 0,
        "raw_event": {
            "key_base64": _bytes_base64(key),
            "value_base64": _bytes_base64(value),
        },
        "raw_key": None,
        "topic": topic,
        "partition": partition,
        "offset": offset,
        "error_detail": f"{type(error).__name__}: {error}",
    }


def _decode_json(
    value: bytes | str | Mapping[str, Any] | None, label: str, allow_null: bool
) -> Any:
    if value is None:
        if allow_null:
            return None
        raise ValueError(f"Debezium {label} is null.")
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"Debezium {label} is not valid UTF-8.") from exc
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Debezium {label} is not valid JSON.") from exc
    raise ValueError(f"Debezium {label} has unsupported type {type(value).__name__}.")


def _dataset_from_topic(topic: str, allow_unknown: bool = False) -> str:
    prefix = "cdc."
    dataset = topic[len(prefix) :] if topic.startswith(prefix) else ""
    if dataset not in DATASETS:
        if allow_unknown:
            return "unclassified"
        raise ValueError(f"Topic {topic!r} is not a configured CDC dataset topic.")
    return dataset


def _primary_key(dataset: str, after: Any, before: Any, key: Any) -> dict[str, Any]:
    configured_keys = DATASETS[dataset].primary_key
    for candidate in (after, before, key):
        if isinstance(candidate, Mapping):
            selected = {
                name: candidate[name]
                for name in configured_keys
                if candidate.get(name) is not None
            }
            if len(selected) == len(configured_keys):
                return selected
    return {}


def _key_fields(key: Any) -> dict[str, Any]:
    return dict(key) if isinstance(key, Mapping) else {}


def _timestamp(value: Any) -> str | None:
    if value is None:
        return None
    try:
        milliseconds = int(value)
    except (TypeError, ValueError):
        return None
    return datetime.fromtimestamp(milliseconds / 1000, tz=UTC).isoformat()


def _bytes_base64(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, str):
        return base64.b64encode(value.encode("utf-8")).decode("ascii")
    return base64.b64encode(
        json.dumps(value, separators=(",", ":"), default=str).encode("utf-8")
    ).decode("ascii")


def _source_position(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, int):
        return value
    text_value = str(value)
    if "/" in text_value:
        high, low = text_value.split("/", 1)
        try:
            return (int(high, 16) << 32) + int(low, 16)
        except ValueError:
            return 0
    try:
        return int(text_value)
    except ValueError:
        return 0
