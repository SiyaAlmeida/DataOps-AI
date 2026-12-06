"""Small JSON producer helper used for CDC dead-letter events and tests."""

import json
import os
from typing import Any


def json_serializer(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), default=str).encode("utf-8")


def json_deserializer(value: bytes | None) -> Any:
    if value is None:
        return None
    return json.loads(value.decode("utf-8"))


def create_producer():
    from kafka import KafkaProducer

    from streaming.kafka.kafka_config import bootstrap_servers

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers(),
        key_serializer=json_serializer,
        value_serializer=json_serializer,
        acks="all",
        retries=5,
        client_id=os.getenv("CDC_PRODUCER_CLIENT_ID", "dataops-cdc-producer"),
    )
