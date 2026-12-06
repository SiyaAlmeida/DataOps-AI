"""CDC health and lag checks stored in the shared DataOps observation history."""

import json
import logging
import os
from datetime import UTC, datetime
from typing import Any
from urllib.error import URLError

from sqlalchemy import Engine, text

from data_quality.integrations.notifications import notify
from streaming.debezium.connector_config import connector_name, connector_status
from streaming.kafka.kafka_config import bootstrap_servers, cdc_topics

logger = logging.getLogger(__name__)


def check_cdc_health(engine: Engine) -> dict[str, Any]:
    connector = _check_connector()
    broker = _check_broker()
    consumer = _check_consumer(engine)
    lag = _consumer_lag()
    status = (
        "failed" if not connector["available"] or not broker["available"] else "passed"
    )
    if status == "passed" and (
        consumer["status"] != "running" or lag.get("lag", 0) != 0
    ):
        status = "warning"

    observations = [
        (
            "cdc.connector.available",
            float(connector["available"]),
            connector["status"],
            connector,
        ),
        ("cdc.broker.available", float(broker["available"]), broker["status"], broker),
        (
            "cdc.consumer.events_processed",
            float(consumer.get("events_processed", 0)),
            "ok",
            consumer,
        ),
        (
            "cdc.consumer.events_rejected",
            float(consumer.get("events_rejected", 0)),
            "warning" if consumer.get("events_rejected") else "ok",
            consumer,
        ),
        (
            "cdc.consumer.lag",
            float(lag.get("lag", 0)),
            "warning" if lag.get("lag", 0) else "ok",
            lag,
        ),
    ]
    _persist_observations(engine, observations)
    _persist_connector(engine, connector)
    result = {
        "status": status,
        "connector": connector,
        "broker": broker,
        "consumer": _json_safe(consumer),
        "lag": lag,
        "checked_at": datetime.now(UTC).isoformat(),
    }
    if status != "passed":
        notify({"title": "CDC health alert", **result})
    return result


def _check_connector() -> dict[str, Any]:
    try:
        body = connector_status()
        connector_state = body.get("connector", {}).get("state", "UNKNOWN").upper()
        task_states = [
            str(item.get("state", "UNKNOWN")).upper() for item in body.get("tasks", [])
        ]
        available = connector_state == "RUNNING" and all(
            state == "RUNNING" for state in task_states
        )
        return {
            "name": connector_name(),
            "available": available,
            "status": "ok" if available else "critical",
            "connector_state": connector_state,
            "task_states": task_states,
            "error": body.get("connector", {}).get("trace"),
        }
    except (OSError, URLError, TimeoutError, RuntimeError) as exc:
        return {
            "name": connector_name(),
            "available": False,
            "status": "critical",
            "error": f"{type(exc).__name__}: {exc}",
        }


def _check_broker() -> dict[str, Any]:
    from kafka.admin import KafkaAdminClient

    try:
        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers(), request_timeout_ms=5000
        )
        try:
            existing = set(admin.list_topics())
        finally:
            admin.close()
        expected = set(cdc_topics())
        missing = sorted(expected - existing)
        available = not missing
        return {
            "available": available,
            "status": "ok" if available else "critical",
            "topics_expected": len(expected),
            "topics_missing": missing,
        }
    except Exception as exc:
        logger.exception("Could not inspect Kafka broker health.")
        return {
            "available": False,
            "status": "critical",
            "error": f"{type(exc).__name__}: {exc}",
        }


def _check_consumer(engine: Engine) -> dict[str, Any]:
    group = os.getenv("CDC_CONSUMER_GROUP", "dataops-cdc-consumer")
    with engine.connect() as connection:
        row = (
            connection.execute(
                text(
                    "SELECT consumer_group, status, heartbeat_at, events_processed, "
                    "events_rejected, duplicate_events, last_event_at, last_error "
                    "FROM dataops.cdc_consumer_status WHERE consumer_group = :group"
                ),
                {"group": group},
            )
            .mappings()
            .one_or_none()
        )
    if row is None:
        return {"consumer_group": group, "status": "not_started"}
    result = dict(row)
    heartbeat = result["heartbeat_at"]
    if heartbeat and (datetime.now(UTC) - _utc(heartbeat)).total_seconds() > int(
        os.getenv("CDC_CONSUMER_STALE_SECONDS", "120")
    ):
        result["status"] = "stale"
    return result


def _consumer_lag() -> dict[str, Any]:
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers(),
        group_id=os.getenv("CDC_CONSUMER_GROUP", "dataops-cdc-consumer"),
        enable_auto_commit=False,
        request_timeout_ms=5000,
        consumer_timeout_ms=1000,
    )
    try:
        partitions = []
        for topic in cdc_topics():
            available = consumer.partitions_for_topic(topic) or set()
            partitions.extend(TopicPartition(topic, number) for number in available)
        if not partitions:
            return {"lag": 0, "partitions": 0}
        consumer.assign(partitions)
        end_offsets = consumer.end_offsets(partitions)
        committed_offsets = {
            partition: consumer.committed(partition) for partition in partitions
        }
        beginnings = consumer.beginning_offsets(partitions)
        lag = sum(
            max(
                0,
                end_offsets[partition]
                - (
                    committed_offsets[partition]
                    if committed_offsets[partition] is not None
                    else beginnings[partition]
                ),
            )
            for partition in partitions
        )
        return {"lag": lag, "partitions": len(partitions)}
    except Exception as exc:
        logger.exception("Could not calculate Kafka consumer lag.")
        return {"lag": -1, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        consumer.close()


def _persist_connector(engine: Engine, connector: dict[str, Any]) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO dataops.cdc_connectors "
                "(connector_name, connector_type, status, topic_prefix, last_checked_at, "
                "connector_state, error_detail) "
                "VALUES (:name, 'postgres', :status, 'cdc', now(), CAST(:state AS jsonb), :error) "
                "ON CONFLICT (connector_name) DO UPDATE SET status = EXCLUDED.status, "
                "last_checked_at = now(), connector_state = EXCLUDED.connector_state, "
                "error_detail = EXCLUDED.error_detail, updated_at = now()"
            ),
            {
                "name": connector["name"],
                "status": connector["connector_state"]
                if connector.get("available")
                else "FAILED",
                "state": json.dumps(connector, default=str),
                "error": connector.get("error"),
            },
        )


def _persist_observations(
    engine: Engine,
    observations: list[tuple[str, float, str, dict[str, Any]]],
) -> None:
    with engine.begin() as connection:
        for metric, value, status, details in observations:
            connection.execute(
                text(
                    "INSERT INTO dataops.dataset_observations "
                    "(id, dataset_name, layer, metric_name, metric_value, status, details) "
                    "VALUES (gen_random_uuid(), 'cdc', 'pipeline', :metric, :value, "
                    ":status, CAST(:details AS jsonb))"
                ),
                {
                    "metric": metric,
                    "value": value,
                    "status": status,
                    "details": json.dumps(details, default=str),
                },
            )


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, datetime):
        return value.isoformat()
    return value
