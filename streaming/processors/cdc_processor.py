"""Persist and apply one at-least-once Debezium message."""

import logging
import os
from typing import Any

from streaming.debezium.event_parser import malformed_event, parse_event
from streaming.processors.cdc_repository import CdcRepository
from streaming.storage.bronze_writer import CdcBronzeWriter

logger = logging.getLogger(__name__)


class CdcProcessor:
    def __init__(
        self,
        repository: CdcRepository,
        bronze_writer: CdcBronzeWriter,
        dead_letter_producer: Any | None = None,
    ) -> None:
        self.repository = repository
        self.bronze_writer = bronze_writer
        self.dead_letter_producer = dead_letter_producer
        self.dlq_topic = os.getenv("CDC_DLQ_TOPIC", "cdc.dlq")

    def process(self, message: Any) -> dict[str, Any]:
        try:
            event = parse_event(
                topic=message.topic,
                partition=message.partition,
                offset=message.offset,
                key=message.key,
                value=message.value,
                timestamp_ms=message.timestamp[1]
                if getattr(message, "timestamp", None) and message.timestamp[1] >= 0
                else None,
            )
            rejected = False
        except (ValueError, TypeError, UnicodeError) as exc:
            event = malformed_event(
                topic=message.topic,
                partition=message.partition,
                offset=message.offset,
                key=message.key,
                value=message.value,
                error=exc,
                timestamp_ms=message.timestamp[1]
                if getattr(message, "timestamp", None) and message.timestamp[1] >= 0
                else None,
            )
            rejected = True

        if self.repository.is_processed(event["event_id"]):
            self.repository.record_duplicate(event)
            logger.info("Skipped duplicate CDC delivery event_id=%s", event["event_id"])
            return {"status": "duplicate", "event_id": event["event_id"]}

        bronze_path = self.bronze_writer.write_event(event)
        if rejected:
            if self.dead_letter_producer is None:
                raise RuntimeError(
                    "Malformed CDC events require a configured dead-letter producer."
                )
            future = self.dead_letter_producer.send(
                self.dlq_topic,
                key={"event_id": event["event_id"]},
                value=event,
            )
            future.get(timeout=int(os.getenv("CDC_DLQ_TIMEOUT_SECONDS", "10")))
        inserted = self.repository.persist_event(
            event, bronze_path=bronze_path, rejected=rejected
        )
        return {
            "status": "rejected" if rejected else "processed",
            "event_id": event["event_id"],
            "bronze_path": bronze_path,
            "stored": inserted,
        }
