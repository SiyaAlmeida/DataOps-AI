"""Idempotency ledger, current-state overlay, offsets, and CDC telemetry."""

import json
import os
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Engine, text

from streaming.processors.event_transformer import (
    canonical_record_key,
    current_state_change,
)


class CdcRepository:
    def __init__(self, engine: Engine, consumer_group: str) -> None:
        self.engine = engine
        self.consumer_group = consumer_group

    def is_processed(self, event_id: str) -> bool:
        with self.engine.connect() as connection:
            return bool(
                connection.execute(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM dataops.cdc_events WHERE event_id = :id)"
                    ),
                    {"id": event_id},
                ).scalar_one()
            )

    def start_consumer(self) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO dataops.cdc_consumer_status "
                    "(consumer_group, status, host_name) VALUES (:group, 'running', :host) "
                    "ON CONFLICT (consumer_group) DO UPDATE SET status = 'running', "
                    "host_name = EXCLUDED.host_name, started_at = now(), heartbeat_at = now(), "
                    "last_error = NULL, updated_at = now()"
                ),
                {"group": self.consumer_group, "host": os.getenv("HOSTNAME")},
            )

    def stop_consumer(self, error: str | None = None) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE dataops.cdc_consumer_status SET status = :status, "
                    "last_error = :error, heartbeat_at = now(), updated_at = now() "
                    "WHERE consumer_group = :group"
                ),
                {
                    "group": self.consumer_group,
                    "status": "failed" if error else "stopped",
                    "error": error,
                },
            )

    def heartbeat(self) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE dataops.cdc_consumer_status SET heartbeat_at = now(), "
                    "updated_at = now() WHERE consumer_group = :group"
                ),
                {"group": self.consumer_group},
            )

    def persist_event(
        self, event: dict[str, Any], bronze_path: str, rejected: bool = False
    ) -> bool:
        status = "rejected" if rejected else "processed"
        event_key = event.get("primary_key") or {}
        record_key = canonical_record_key(event_key) if event_key else "{}"
        state_change = current_state_change(event) if not rejected else None
        source = event.get("source") or {}
        state_position = _source_position(source.get("lsn"))

        with self.engine.begin() as connection:
            inserted = connection.execute(
                text(
                    "INSERT INTO dataops.cdc_events "
                    "(event_id, dataset_name, operation, event_key, topic, partition_id, "
                    "offset_id, event_timestamp, source_timestamp_ms, status, bronze_path, error_detail) "
                    "VALUES (:id, :dataset, :operation, CAST(:key AS jsonb), :topic, :partition, "
                    ":offset, :event_timestamp, :source_ms, :status, :bronze_path, :error) "
                    "ON CONFLICT (event_id) DO NOTHING RETURNING event_id"
                ),
                {
                    "id": event["event_id"],
                    "dataset": event["dataset"],
                    "operation": event["operation"],
                    "key": json.dumps(event_key, default=str),
                    "topic": event["topic"],
                    "partition": event["partition"],
                    "offset": event["offset"],
                    "event_timestamp": event.get("event_timestamp"),
                    "source_ms": event.get("source_timestamp_ms", 0),
                    "status": status,
                    "bronze_path": bronze_path,
                    "error": event.get("error_detail"),
                },
            ).scalar_one_or_none()
            if inserted is None:
                self._record_offset(connection, event)
                self._record_counters(connection, processed=0, rejected=0, duplicate=1)
                return False

            if state_change is not None:
                connection.execute(
                    text(
                        "INSERT INTO dataops.cdc_current_state "
                        "(dataset_name, record_key, row_data, is_deleted, source_timestamp_ms, "
                        "source_position, topic, partition_id, offset_id) "
                        "VALUES (:dataset, :record_key, CAST(:row_data AS jsonb), :is_deleted, "
                        ":source_ms, :source_position, :topic, :partition, :offset) "
                        "ON CONFLICT (dataset_name, record_key) DO UPDATE SET "
                        "row_data = CASE WHEN EXCLUDED.is_deleted "
                        "THEN dataops.cdc_current_state.row_data "
                        "ELSE EXCLUDED.row_data END, "
                        "is_deleted = EXCLUDED.is_deleted, "
                        "source_timestamp_ms = EXCLUDED.source_timestamp_ms, "
                        "source_position = EXCLUDED.source_position, topic = EXCLUDED.topic, "
                        "partition_id = EXCLUDED.partition_id, offset_id = EXCLUDED.offset_id, "
                        "updated_at = now() "
                        "WHERE (EXCLUDED.source_timestamp_ms, EXCLUDED.source_position) >= "
                        "(dataops.cdc_current_state.source_timestamp_ms, "
                        "dataops.cdc_current_state.source_position)"
                    ),
                    {
                        "dataset": event["dataset"],
                        "record_key": record_key,
                        "row_data": json.dumps(state_change["row_data"], default=str),
                        "is_deleted": state_change["is_deleted"],
                        "source_ms": event.get("source_timestamp_ms", 0),
                        "source_position": event.get("source_position", state_position),
                        "topic": event["topic"],
                        "partition": event["partition"],
                        "offset": event["offset"],
                    },
                )
            self._record_offset(connection, event)
            self._record_counters(
                connection,
                processed=0 if rejected else 1,
                rejected=1 if rejected else 0,
                duplicate=0,
                last_event_at=event.get("event_timestamp"),
                error=event.get("error_detail") if rejected else None,
            )
            self._record_observations(connection, event, rejected)
        return True

    def record_duplicate(self, event: dict[str, Any]) -> None:
        with self.engine.begin() as connection:
            self._record_offset(connection, event)
            self._record_counters(connection, processed=0, rejected=0, duplicate=1)
            self._record_observations(connection, event, False, duplicate=True)

    def record_error(self, error: str) -> None:
        with self.engine.begin() as connection:
            connection.execute(
                text(
                    "UPDATE dataops.cdc_consumer_status SET status = 'degraded', "
                    "last_error = :error, heartbeat_at = now(), updated_at = now() "
                    "WHERE consumer_group = :group"
                ),
                {"group": self.consumer_group, "error": error[:4000]},
            )

    def consumer_status(self) -> dict[str, Any] | None:
        with self.engine.connect() as connection:
            row = (
                connection.execute(
                    text(
                        "SELECT consumer_group, status, heartbeat_at, events_processed, "
                        "events_rejected, duplicate_events, last_event_at, last_error "
                        "FROM dataops.cdc_consumer_status WHERE consumer_group = :group"
                    ),
                    {"group": self.consumer_group},
                )
                .mappings()
                .one_or_none()
            )
        return dict(row) if row else None

    def _record_offset(self, connection: Any, event: dict[str, Any]) -> None:
        connection.execute(
            text(
                "INSERT INTO dataops.cdc_consumer_offsets "
                "(consumer_group, topic, partition_id, last_processed_offset, last_event_id) "
                "VALUES (:group, :topic, :partition, :offset, :event_id) "
                "ON CONFLICT (consumer_group, topic, partition_id) DO UPDATE SET "
                "last_processed_offset = GREATEST(dataops.cdc_consumer_offsets.last_processed_offset, "
                "EXCLUDED.last_processed_offset), last_event_id = EXCLUDED.last_event_id, "
                "processed_at = now()"
            ),
            {
                "group": self.consumer_group,
                "topic": event["topic"],
                "partition": event["partition"],
                "offset": event["offset"],
                "event_id": event["event_id"],
            },
        )

    def _record_counters(
        self,
        connection: Any,
        processed: int,
        rejected: int,
        duplicate: int,
        last_event_at: str | None = None,
        error: str | None = None,
    ) -> None:
        connection.execute(
            text(
                "INSERT INTO dataops.cdc_consumer_status "
                "(consumer_group, status, events_processed, events_rejected, duplicate_events, "
                "last_event_at, last_error) VALUES (:group, 'running', :processed, :rejected, "
                ":duplicate, :event_at, :error) "
                "ON CONFLICT (consumer_group) DO UPDATE SET status = 'running', "
                "heartbeat_at = now(), events_processed = "
                "dataops.cdc_consumer_status.events_processed + EXCLUDED.events_processed, "
                "events_rejected = dataops.cdc_consumer_status.events_rejected + EXCLUDED.events_rejected, "
                "duplicate_events = dataops.cdc_consumer_status.duplicate_events + EXCLUDED.duplicate_events, "
                "last_event_at = coalesce(EXCLUDED.last_event_at, dataops.cdc_consumer_status.last_event_at), "
                "last_error = EXCLUDED.last_error, "
                "updated_at = now()"
            ),
            {
                "group": self.consumer_group,
                "processed": processed,
                "rejected": rejected,
                "duplicate": duplicate,
                "event_at": last_event_at,
                "error": error[:4000] if error else None,
            },
        )

    def _record_observations(
        self,
        connection: Any,
        event: dict[str, Any],
        rejected: bool,
        duplicate: bool = False,
    ) -> None:
        event_time = event.get("event_timestamp")
        latency_ms = None
        if event_time:
            try:
                occurred = datetime.fromisoformat(event_time)
                if occurred.tzinfo is None:
                    occurred = occurred.replace(tzinfo=UTC)
                latency_ms = max(
                    0.0,
                    (datetime.now(UTC) - occurred.astimezone(UTC)).total_seconds()
                    * 1000,
                )
            except ValueError:
                latency_ms = None
        measurements = [
            (
                "cdc.events.processed",
                0.0 if rejected or duplicate else 1.0,
                "ok",
            ),
            (
                "cdc.events.rejected",
                1.0 if rejected else 0.0,
                "warning" if rejected else "ok",
            ),
            (
                "cdc.events.duplicates",
                1.0 if duplicate else 0.0,
                "warning" if duplicate else "ok",
            ),
        ]
        if latency_ms is not None:
            measurements.append(("cdc.event.latency_ms", latency_ms, "ok"))
        for metric, value, status in measurements:
            connection.execute(
                text(
                    "INSERT INTO dataops.dataset_observations "
                    "(id, dataset_name, layer, metric_name, metric_value, status, details) "
                    "VALUES (gen_random_uuid(), :dataset, 'pipeline', :metric, :value, "
                    ":status, CAST(:details AS jsonb))"
                ),
                {
                    "dataset": f"cdc_{event['dataset']}",
                    "metric": metric,
                    "value": value,
                    "status": status,
                    "details": json.dumps(
                        {
                            "consumer_group": self.consumer_group,
                            "topic": event["topic"],
                            "partition": event["partition"],
                            "offset": event["offset"],
                            "event_id": event["event_id"],
                        }
                    ),
                },
            )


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
