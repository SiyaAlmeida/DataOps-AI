"""Environment-backed Kafka client configuration."""

import os


def bootstrap_servers() -> list[str]:
    servers = [
        value.strip()
        for value in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
        if value.strip()
    ]
    if not servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS must contain at least one broker.")
    return servers


def consumer_config() -> dict[str, object]:
    return {
        "bootstrap_servers": bootstrap_servers(),
        "group_id": os.getenv("CDC_CONSUMER_GROUP", "dataops-cdc-consumer"),
        "enable_auto_commit": False,
        "auto_offset_reset": os.getenv("CDC_AUTO_OFFSET_RESET", "earliest"),
        "max_poll_records": int(os.getenv("CDC_MAX_POLL_RECORDS", "100")),
        "max_poll_interval_ms": int(os.getenv("CDC_MAX_POLL_INTERVAL_MS", "300000")),
    }


def cdc_topics() -> list[str]:
    configured = os.getenv("CDC_TOPICS")
    if configured:
        topics = [value.strip() for value in configured.split(",") if value.strip()]
    else:
        topics = [
            f"cdc.{dataset}"
            for dataset in (
                "customers",
                "orders",
                "order_items",
                "payments",
                "products",
                "inventory",
                "shipments",
                "returns",
            )
        ]
    if not topics:
        raise ValueError("CDC_TOPICS must contain at least one topic.")
    return topics
