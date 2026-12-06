"""Debezium JSON event parsing and serialization tests."""

import json

import pytest

from streaming.debezium.event_parser import malformed_event, parse_event
from streaming.kafka.producer import json_deserializer, json_serializer
from streaming.processors.event_transformer import (
    canonical_record_key,
    current_state_change,
)


@pytest.mark.parametrize(
    ("operation", "expected"),
    [("c", "insert"), ("u", "update"), ("d", "delete"), ("r", "snapshot")],
)
def test_debezium_operations_use_key_fallback_and_preserve_raw_envelope(
    operation, expected
) -> None:
    after = (
        {"id": "customer-1", "email": "new@example.test"} if operation != "d" else None
    )
    before = (
        {"id": "customer-1", "email": "old@example.test"} if operation == "d" else None
    )
    raw = {
        "before": before,
        "after": after,
        "source": {
            "db": "dataops_ai",
            "schema": "source",
            "table": "customers",
            "lsn": "0/10",
            "ts_ms": 1000,
        },
        "op": operation,
        "ts_ms": 1200,
    }

    event = parse_event(
        "cdc.customers",
        1,
        23,
        b'{"id":"customer-1"}',
        json.dumps(raw).encode(),
        timestamp_ms=1300,
    )

    assert event["operation"] == expected
    assert event["primary_key"] == {"id": "customer-1"}
    assert event["before"] == before
    assert event["after"] == after
    assert event["source"]["table"] == "customers"
    assert event["source_timestamp_ms"] == 1000
    assert event["source_position"] == 16
    assert event["raw_event"] == raw
    assert event["offset"] == 23


def test_snapshot_envelope_and_tombstone_message() -> None:
    payload = {
        "payload": {
            "before": None,
            "after": {"id": "c1", "email": "snapshot@example.test"},
            "source": {"table": "customers", "ts_ms": 10},
            "op": "r",
            "ts_ms": 11,
        }
    }
    snapshot = parse_event("cdc.customers", 0, 1, None, payload)
    tombstone = parse_event(
        "cdc.customers", 0, 2, b'{"id":"c1"}', None, timestamp_ms=12
    )

    assert snapshot["operation"] == "snapshot"
    assert tombstone["operation"] == "tombstone"
    assert tombstone["primary_key"] == {"id": "c1"}
    assert tombstone["raw_event"] is None


@pytest.mark.parametrize(
    "value",
    [
        b"{malformed",
        b'{"op":"x"}',
        b'{"op":"u","before":null,"after":null}',
    ],
)
def test_malformed_events_are_explicitly_rejected(value: bytes) -> None:
    with pytest.raises((ValueError, TypeError)):
        parse_event("cdc.customers", 0, 4, b'{"id":"c1"}', value)

    malformed = malformed_event(
        "cdc.customers", 0, 4, b'{"id":"c1"}', value, ValueError("invalid event")
    )
    assert malformed["operation"] == "malformed"
    assert malformed["raw_event"]["value_base64"]


def test_missing_primary_key_without_debezium_key_is_rejected() -> None:
    value = b'{"op":"c","after":{"email":"missing-primary-key"}}'

    with pytest.raises(ValueError, match="primary key"):
        parse_event("cdc.customers", 0, 4, None, value)


def test_json_serialization_round_trip_and_current_state_transformations() -> None:
    value = {"event_id": "id-1", "at": "2026-01-01T00:00:00Z"}
    encoded = json_serializer(value)
    assert json_deserializer(encoded) == value
    assert json_deserializer(None) is None
    assert canonical_record_key({"id": "c1"}) == '{"id":"c1"}'
    assert current_state_change({"operation": "delete", "before": {"id": "c1"}}) == {
        "row_data": {"id": "c1"},
        "is_deleted": True,
    }
    assert current_state_change({"operation": "tombstone"}) is None
