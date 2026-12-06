"""CDC Bronze durability, duplicate handling, and commit ordering."""

from datetime import date
from types import SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

from streaming.kafka.consumer import CdcConsumer
from streaming.processors.cdc_processor import CdcProcessor
from streaming.processors.event_transformer import current_state_change
from streaming.storage.bronze_writer import CdcBronzeWriter


class FakeRepository:
    def __init__(self) -> None:
        self.known = set()
        self.events = []
        self.duplicates = []
        self.errors = []

    def is_processed(self, event_id):
        return event_id in self.known

    def persist_event(self, event, bronze_path, rejected=False):
        self.known.add(event["event_id"])
        self.events.append((event, bronze_path, rejected))
        return True

    def record_duplicate(self, event):
        self.duplicates.append(event)

    def record_error(self, error):
        self.errors.append(error)


class FakeWriter:
    def __init__(self):
        self.events = []

    def write_event(self, event):
        self.events.append(event)
        return "bronze/cdc_customers/event.parquet"


class FakeFuture:
    def get(self, timeout):
        return None


class FakeProducer:
    def __init__(self):
        self.messages = []

    def send(self, topic, key, value):
        self.messages.append((topic, key, value))
        return FakeFuture()


def message(value, offset=0):
    return SimpleNamespace(
        topic="cdc.customers",
        partition=0,
        offset=offset,
        key=b'{"id":"c1"}',
        value=value,
        timestamp=(0, 1000),
    )


def test_processor_persists_before_reporting_success_and_deduplicates() -> None:
    repository, writer, producer = FakeRepository(), FakeWriter(), FakeProducer()
    processor = CdcProcessor(repository, writer, producer)
    value = b'{"before":null,"after":{"id":"c1","email":"a@example.test"},"op":"c","source":{"table":"customers","ts_ms":1000},"ts_ms":1100}'

    first = processor.process(message(value, offset=3))
    duplicate = processor.process(message(value, offset=3))

    assert first["status"] == "processed"
    assert duplicate["status"] == "duplicate"
    assert len(writer.events) == 1
    assert len(repository.events) == 1
    assert len(repository.duplicates) == 1


def test_malformed_event_is_written_to_bronze_and_dead_lettered() -> None:
    repository, writer, producer = FakeRepository(), FakeWriter(), FakeProducer()
    processor = CdcProcessor(repository, writer, producer)

    result = processor.process(message(b"bad json", offset=8))

    assert result["status"] == "rejected"
    assert repository.events[0][2] is True
    assert producer.messages[0][0] == "cdc.dlq"
    assert writer.events[0]["raw_event"]["value_base64"]


def test_bronze_writer_preserves_event_metadata_and_uses_cdc_dataset() -> None:
    class Store:
        def write_records(self, *args, **kwargs):
            self.call = (args, kwargs)
            return "bronze/cdc_customers/part.parquet"

    store = Store()
    event = {
        "event_id": "event-1",
        "dataset": "customers",
        "operation": "update",
        "source": {"db": "dataops_ai"},
        "primary_key": {"id": "c1"},
        "before": {"email": "old@example.test"},
        "after": {"email": "new@example.test"},
        "event_timestamp": "2026-12-02T10:00:00+00:00",
        "source_timestamp_ms": 100,
        "raw_event": {"op": "u"},
        "raw_key": {"id": "c1"},
        "topic": "cdc.customers",
        "partition": 2,
        "offset": 5,
    }

    writer = CdcBronzeWriter(store)
    path = writer.write_event(event)
    retry_path = writer.write_event(event)

    args, kwargs = store.call
    assert path == "bronze/cdc_customers/part.parquet"
    assert retry_path == path
    assert args[:3] == ("bronze", "cdc_customers", date(2026, 12, 2))
    assert args[3] == uuid5(NAMESPACE_URL, "dataops-cdc:event-1")
    assert kwargs["immutable"] is True
    record = args[4][0]
    assert record["_cdc"]["offset"] == 5
    assert record["_before"] == {"email": "old@example.test"}
    assert record["_raw_event"] == {"op": "u"}


def test_consumer_commits_only_after_processing_and_seeks_failed_offset(
    monkeypatch,
) -> None:
    class Partition:
        topic = "cdc.customers"
        partition = 0

    events = []

    class FakeProcessor:
        def process(self, item):
            events.append(("processed", item.offset))
            if item.offset == 4:
                raise RuntimeError("storage unavailable")
            return {"status": "processed"}

    class FakeKafkaConsumer:
        def commit(self, offsets):
            events.append(("commit", next(iter(offsets.values())).offset))

        def seek(self, _partition, offset):
            events.append(("seek", offset))

    consumer = CdcConsumer.__new__(CdcConsumer)
    consumer.processor = FakeProcessor()
    consumer.consumer = FakeKafkaConsumer()
    consumer.repository = SimpleNamespace(
        record_error=lambda error: events.append(("error", error))
    )
    consumer.retry_delay = 0
    consumer._process_poll(
        {
            Partition(): [
                SimpleNamespace(offset=3),
                SimpleNamespace(offset=4),
                SimpleNamespace(offset=5),
            ]
        }
    )

    assert events[0:2] == [("processed", 3), ("commit", 4)]
    assert ("seek", 4) in events
    assert ("processed", 5) not in events


def test_consumer_failure_is_not_overwritten_by_stopped_status(monkeypatch) -> None:
    events = []

    class FakeRepository:
        def start_consumer(self):
            events.append(("start", None))

        def stop_consumer(self, error=None):
            events.append(("stop", error))

    class FakeKafkaConsumer:
        def subscribe(self, topics):
            events.append(("subscribe", topics))

        def poll(self, **_kwargs):
            raise RuntimeError("broker unavailable")

        def close(self):
            events.append(("close", None))

    monkeypatch.setattr(
        "streaming.kafka.consumer.cdc_topics", lambda: ["cdc.customers"]
    )
    consumer = CdcConsumer.__new__(CdcConsumer)
    consumer.group_id = "test-consumer"
    consumer.repository = FakeRepository()
    consumer.consumer = FakeKafkaConsumer()
    consumer._running = False
    consumer.poll_timeout_ms = 100
    consumer.max_records = 1

    with pytest.raises(RuntimeError, match="broker unavailable"):
        consumer.run()

    assert events[-2:] == [
        ("close", None),
        ("stop", "RuntimeError: broker unavailable"),
    ]


def test_delete_and_update_state_changes_do_not_create_business_double_counts() -> None:
    update = current_state_change(
        {"operation": "update", "after": {"id": "o1", "total_amount": "10.00"}}
    )
    deletion = current_state_change(
        {"operation": "delete", "before": {"id": "o1", "total_amount": "10.00"}}
    )

    assert update == {
        "row_data": {"id": "o1", "total_amount": "10.00"},
        "is_deleted": False,
    }
    assert deletion["is_deleted"] is True
