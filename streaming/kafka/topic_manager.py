"""Create the bounded development topics used by the CDC connector and consumer."""

import os


def managed_topics() -> list[str]:
    from streaming.kafka.kafka_config import cdc_topics

    return sorted(set(cdc_topics() + [os.getenv("CDC_DLQ_TOPIC", "cdc.dlq")]))


def ensure_topics() -> list[str]:
    from kafka.admin import KafkaAdminClient, NewTopic

    from streaming.kafka.kafka_config import bootstrap_servers

    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers(),
        client_id="dataops-cdc-topic-manager",
    )
    try:
        existing = set(admin.list_topics())
        topics = [
            NewTopic(
                name=name,
                num_partitions=int(os.getenv("CDC_TOPIC_PARTITIONS", "3")),
                replication_factor=1,
                topic_configs={
                    "retention.ms": os.getenv(
                        "CDC_TOPIC_RETENTION_MS", str(7 * 24 * 60 * 60 * 1000)
                    ),
                    "cleanup.policy": "delete",
                },
            )
            for name in managed_topics()
            if name not in existing
        ]
        if topics:
            admin.create_topics(new_topics=topics, validate_only=False)
        return managed_topics()
    finally:
        admin.close()


if __name__ == "__main__":
    print("\n".join(ensure_topics()))
