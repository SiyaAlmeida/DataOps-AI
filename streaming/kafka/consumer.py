"""Long-running Kafka consumer; offsets are committed only after durable processing."""

import logging
import os
import time
from typing import Any

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata
from sqlalchemy import Engine

from streaming.kafka.kafka_config import cdc_topics, consumer_config
from streaming.processors.cdc_processor import CdcProcessor
from streaming.processors.cdc_repository import CdcRepository

logger = logging.getLogger(__name__)


class CdcConsumer:
    def __init__(
        self,
        engine: Engine,
        processor: CdcProcessor,
        consumer: Any | None = None,
    ) -> None:
        self.group_id = os.getenv("CDC_CONSUMER_GROUP", "dataops-cdc-consumer")
        self.engine = engine
        self.repository = CdcRepository(engine, self.group_id)
        self.processor = processor
        self.consumer = consumer or KafkaConsumer(**consumer_config())
        self.retry_delay = float(os.getenv("CDC_RETRY_DELAY_SECONDS", "2"))
        self.poll_timeout_ms = int(os.getenv("CDC_POLL_TIMEOUT_MS", "1000"))
        self.max_records = int(os.getenv("CDC_MAX_POLL_RECORDS", "100"))
        self._running = False
        self.heartbeat_seconds = int(os.getenv("CDC_HEARTBEAT_SECONDS", "15"))
        self._last_heartbeat = 0.0

    def run(self) -> None:
        failure = None
        started = False
        try:
            topics = cdc_topics()
            self.repository.start_consumer()
            started = True
            self.consumer.subscribe(topics)
            self._running = True
            logger.info(
                "CDC consumer started group=%s topics=%s",
                self.group_id,
                ",".join(topics),
            )
            while self._running:
                records = self.consumer.poll(
                    timeout_ms=self.poll_timeout_ms, max_records=self.max_records
                )
                if not records:
                    if (
                        time.monotonic() - self._last_heartbeat
                        >= self.heartbeat_seconds
                    ):
                        self.repository.heartbeat()
                        self._last_heartbeat = time.monotonic()
                    continue
                self._process_poll(records)
        except BaseException as exc:
            if not isinstance(exc, KeyboardInterrupt):
                failure = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            self._running = False
            try:
                self.consumer.close()
            finally:
                if started:
                    self.repository.stop_consumer(failure)

    def stop(self) -> None:
        self._running = False

    def _process_poll(self, records: dict[Any, list[Any]]) -> None:
        for topic_partition in sorted(
            records, key=lambda item: (item.topic, item.partition)
        ):
            for message in records[topic_partition]:
                try:
                    result = self.processor.process(message)
                    self.consumer.commit(
                        offsets={
                            topic_partition: OffsetAndMetadata(
                                message.offset + 1, "", -1
                            )
                        }
                    )
                    logger.debug("CDC event handled: %s", result)
                except Exception as exc:
                    detail = f"{type(exc).__name__}: {exc}"
                    logger.exception(
                        "CDC record was not committed topic=%s partition=%s offset=%s",
                        topic_partition.topic,
                        topic_partition.partition,
                        message.offset,
                    )
                    self.repository.record_error(detail)
                    self.consumer.seek(topic_partition, message.offset)
                    time.sleep(self.retry_delay)
                    break
