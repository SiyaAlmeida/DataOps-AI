"""Connector, idempotency, watermark, and retry tests for ingestion."""

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.pool import StaticPool

from ingestion.config.source_config import DatasetSpec
from ingestion.loaders.base_loader import IngestionRunner
from ingestion.sources.api_source import ApiSource
from ingestion.sources.base_connector import SourceRecord, SourceRejection
from ingestion.sources.csv_source import CsvSource
from ingestion.sources.json_source import JsonSource
from ingestion.sources.postgres_source import PostgresSource
from ingestion.validation.record_validator import RecordValidationError, validate_record
from ingestion.watermark.watermark_repository import WatermarkRepository
from processing.python.bronze.writer import BronzeBatchWriter
from storage.object_store import ParquetObjectStore

SPEC = DatasetSpec(
    name="customers",
    schema="source",
    table="customers",
    primary_key=("id",),
    fields={"id": str, "name": str, "updated_at": "datetime"},
    required=frozenset({"id", "name", "updated_at"}),
    watermark_column="updated_at",
    tie_breaker="id",
)


class FakeTracker:
    def __init__(self) -> None:
        self.ids = {name: uuid4() for name in ("data_source_id", "dataset_id", "pipeline_id", "run_id", "batch_id")}
        self.finishes: list[dict[str, Any]] = []
        self.rejections: list[tuple[Any, ...]] = []

    def start(self, *_: Any, **__: Any) -> dict[str, Any]:
        return self.ids

    def reject(self, *args: Any) -> None:
        self.rejections.append(args)

    def progress(self, *_: Any, **__: Any) -> None:
        return None

    def finish(self, *args: Any, **kwargs: Any) -> None:
        self.finishes.append({"args": args, "kwargs": kwargs})


class FakeWatermarks:
    def __init__(self) -> None:
        self.cursor: dict[str, Any] | None = None

    def get(self, *_: Any) -> dict[str, Any] | None:
        return self.cursor

    @staticmethod
    def serialize(cursor: dict[str, Any] | None) -> str | None:
        return WatermarkRepository.serialize(cursor)


class ListSource:
    def __init__(self, rows: list[dict[str, Any]], rejects: list[SourceRejection] | None = None) -> None:
        self.rows = rows
        self.rejects = rejects or []

    def records(self, watermark: dict[str, Any] | None = None):
        del watermark
        for index, row in enumerate(self.rows):
            yield SourceRecord(row, f"list:{index + 1}")

    def rejected(self):
        return iter(self.rejects)


def sqlite_engine():
    engine = create_engine("sqlite://", poolclass=StaticPool)

    @event.listens_for(engine, "connect")
    def attach_source(connection: Any, _: Any) -> None:
        connection.execute("ATTACH DATABASE ':memory:' AS source")

    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE source.customers (id TEXT PRIMARY KEY, name TEXT NOT NULL, updated_at TEXT NOT NULL)"
        )
    return engine


def build_runner(engine: Any) -> tuple[IngestionRunner, FakeTracker, FakeWatermarks]:
    tracker = FakeTracker()
    runner = IngestionRunner(engine, tracker)
    watermarks = FakeWatermarks()
    runner.watermarks = watermarks
    original_finish = tracker.finish

    def finish(*args: Any, **kwargs: Any) -> None:
        original_finish(*args, **kwargs)
        if kwargs.get("watermark_cursor"):
            watermarks.cursor = kwargs["watermark_cursor"]

    tracker.finish = finish  # type: ignore[method-assign]
    return runner, tracker, watermarks


def row(record_id: str, name: str = "Ada") -> dict[str, Any]:
    return {"id": record_id, "name": name, "updated_at": datetime(2026, 1, 1, tzinfo=UTC)}


def test_csv_streaming_chunks_and_rejects_bad_rows(tmp_path: Path) -> None:
    path = tmp_path / "customers.csv"
    path.write_text("id,name,updated_at\n1,Ada,2026-01-01T00:00:00+00:00\n2,Grace\n3,Lin,2026-01-03T00:00:00+00:00,extra\n", encoding="utf-8")
    source = CsvSource(path, expected_fields=("id", "name", "updated_at"), chunk_size=1)
    records = list(source.records())
    clean_records = [record for record in records if isinstance(record, SourceRecord)]
    rejects = [record for record in records if isinstance(record, SourceRejection)]
    assert [record.data["id"] for record in clean_records] == ["1", "2"]
    assert len(rejects) == 1
    assert "more fields" in rejects[0].reason


def test_json_array_and_jsonl_malformed_record_handling(tmp_path: Path) -> None:
    array_path = tmp_path / "array.json"
    array_path.write_text(json.dumps([{"id": 1}, "not-an-object"]), encoding="utf-8")
    array_source = JsonSource(array_path, expected_fields=("id",))
    array_records = list(array_source.records())
    assert sum(isinstance(record, SourceRecord) for record in array_records) == 1
    assert sum(isinstance(record, SourceRejection) for record in array_records) == 1

    jsonl_path = tmp_path / "rows.jsonl"
    jsonl_path.write_text('{"id":1}\nnot-json\n{"missing":true}\n', encoding="utf-8")
    jsonl_source = JsonSource(jsonl_path, expected_fields=("id",))
    jsonl_records = list(jsonl_source.records())
    assert sum(isinstance(record, SourceRecord) for record in jsonl_records) == 1
    assert sum(isinstance(record, SourceRejection) for record in jsonl_records) == 2


def test_postgres_connector_reads_ordered_records_from_sqlite_source() -> None:
    engine = sqlite_engine()
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO source.customers VALUES ('b', 'Bee', '2026-01-01'), ('a', 'Aye', '2026-01-01')"))
    source = PostgresSource(engine, "source", "customers", primary_key="id", batch_size=1)
    assert [record.data["id"] for record in source.records()] == ["a", "b"]
    incremental = PostgresSource(
        engine,
        "source",
        "customers",
        primary_key="id",
        watermark_column="updated_at",
        watermark_type=str,
        primary_key_type=str,
        batch_size=1,
    )
    assert [
        record.data["id"]
        for record in incremental.records({"value": "2026-01-01", "key": "a"})
    ] == ["b"]
    with pytest.raises(ValueError, match="Unsafe PostgreSQL identifier"):
        PostgresSource(engine, "source; DROP SCHEMA source", "customers")
    engine.dispose()


def test_api_connector_paginates_and_uses_configured_watermark(monkeypatch: pytest.MonkeyPatch) -> None:
    requested: list[str] = []

    class Response:
        def __init__(self, payload: dict[str, Any]) -> None:
            self.payload = payload

        def __enter__(self):
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def read(self) -> bytes:
            return json.dumps(self.payload).encode()

    def fake_urlopen(request: Any, timeout: float):
        requested.append(request.full_url)
        assert timeout == 5
        assert request.get_header("Authorization") == "Bearer test-token"
        if len(requested) == 1:
            return Response({"items": [{"id": 1}], "next": "/page/2"})
        return Response({"items": [{"id": 2}], "next": None})

    monkeypatch.setattr("ingestion.sources.api_source.urlopen", fake_urlopen)
    source = ApiSource(
        "https://example.test/items",
        token="test-token",
        records_path="items",
        next_path="next",
        watermark_parameter="updated_since",
        timeout=5,
    )
    records = list(source.records({"value": "2026-01-01T00:00:00+00:00"}))
    assert [record.data["id"] for record in records] == [1, 2]
    assert "updated_since=2026-01-01" in requested[0]
    assert requested[1] == "https://example.test/page/2"


def test_api_connector_retries_rate_limited_responses(monkeypatch: pytest.MonkeyPatch) -> None:
    responses = iter((429, 200))
    sleeps: list[float] = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def read(self) -> bytes:
            return b'[{"id":1}]'

    def fake_urlopen(*_: Any, **__: Any):
        if next(responses) == 429:
            from urllib.error import HTTPError

            raise HTTPError("https://example.test/items", 429, "rate limited", {}, None)
        return Response()

    monkeypatch.setattr("ingestion.sources.api_source.urlopen", fake_urlopen)
    monkeypatch.setattr("ingestion.sources.api_source.time.sleep", sleeps.append)
    source = ApiSource("https://example.test/items", retries=1, retry_delay=0.25)
    assert len(list(source.records())) == 1
    assert sleeps == [0.25]


def test_full_upsert_rerun_is_idempotent_and_invalid_rows_are_quarantined() -> None:
    engine = sqlite_engine()
    runner, tracker, _ = build_runner(engine)
    clean = row("customer-1")
    source = ListSource([clean, dict(clean), {"id": "bad", "name": "No timestamp"}])
    result = runner.run(source, "test", SPEC, mode="full")
    assert result["status"] == "partial"
    assert (result["records_inserted"], result["records_skipped"], result["records_rejected"]) == (1, 1, 1)
    assert len(tracker.rejections) == 1

    repeated = runner.run(ListSource([clean]), "test", SPEC, mode="full")
    assert repeated["status"] == "succeeded"
    assert repeated["records_skipped"] == 1
    with engine.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM source.customers")).scalar_one() == 1
    engine.dispose()


def test_ingestion_runner_writes_raw_record_to_bronze(tmp_path: Path) -> None:
    engine = sqlite_engine()
    runner, tracker, _ = build_runner(engine)
    store = ParquetObjectStore(backend="local", local_root=tmp_path)
    writer = BronzeBatchWriter(store, "customers", "test", tracker.ids["batch_id"], "2026-12-01")
    raw = row("bronze-record")
    result = runner.run(ListSource([raw]), "test", SPEC, bronze_writer=writer)
    assert result["records_inserted"] == 1
    bronze_path = store.list_parquet("bronze", "customers")[0]
    bronze_record = store.read_records(bronze_path)[0]
    assert bronze_record["_raw"]["id"] == raw["id"]
    assert bronze_record["_metadata"]["batch_id"] == str(tracker.ids["batch_id"])
    engine.dispose()


def test_conflicting_duplicates_are_not_silently_discarded() -> None:
    engine = sqlite_engine()
    runner, tracker, _ = build_runner(engine)
    original = row("same-key", "Original")
    conflict = row("same-key", "Different")
    result = runner.run(ListSource([original, conflict]), "test", SPEC, mode="full")
    assert result["status"] == "partial"
    assert result["records_inserted"] == 1
    assert result["records_rejected"] == 1
    assert "Conflicting duplicate primary key" in tracker.rejections[0][3]
    with engine.connect() as connection:
        assert connection.execute(text("SELECT name FROM source.customers")).scalar_one() == "Original"
    engine.dispose()


def test_partial_incremental_batch_does_not_advance_watermark() -> None:
    engine = sqlite_engine()
    runner, _, watermarks = build_runner(engine)
    result = runner.run(
        ListSource([row("good"), {"id": "bad", "name": "Bad", "updated_at": "not-a-timestamp"}]),
        "test",
        SPEC,
        mode="incremental",
    )
    assert result["status"] == "partial"
    assert watermarks.cursor is None
    engine.dispose()


def test_database_constraint_failure_is_record_level_and_preserves_valid_rows() -> None:
    engine = sqlite_engine()
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE UNIQUE INDEX source.uq_customer_name ON customers (name)")
    runner, tracker, _ = build_runner(engine)
    result = runner.run(
        ListSource([row("first", "Same"), row("second", "Same")]),
        "test",
        SPEC,
        mode="full",
    )
    assert result["status"] == "partial"
    assert result["records_inserted"] == 1
    assert result["records_rejected"] == 1
    assert len(tracker.rejections) == 1
    with engine.connect() as connection:
        assert connection.execute(text("SELECT count(*) FROM source.customers")).scalar_one() == 1
    engine.dispose()


def test_incremental_composite_cursor_handles_equal_timestamps_and_updates() -> None:
    engine = sqlite_engine()
    runner, _, watermarks = build_runner(engine)
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    initial = [row("a"), row("b", "Grace")]
    first = runner.run(ListSource(initial), "test", SPEC, mode="incremental")
    assert first["records_inserted"] == 2
    assert watermarks.cursor == {"value": timestamp.isoformat(), "key": "b"}

    later_same_timestamp = row("c", "Lin")
    second = runner.run(ListSource([*initial, later_same_timestamp]), "test", SPEC, mode="incremental")
    assert second["records_inserted"] == 1
    assert watermarks.cursor["key"] == "c"

    modified = row("c", "Updated")
    third = runner.run(ListSource([modified]), "test", SPEC, mode="incremental", lookback_seconds=60)
    assert third["records_updated"] == 1
    with engine.connect() as connection:
        assert connection.execute(text("SELECT name FROM source.customers WHERE id = 'c'")).scalar_one() == "Updated"
    engine.dispose()


def test_interrupted_extraction_keeps_watermark_and_retry_is_safe() -> None:
    engine = sqlite_engine()
    runner, tracker, watermarks = build_runner(engine)

    class InterruptedSource(ListSource):
        def records(self, watermark: dict[str, Any] | None = None):
            del watermark
            yield SourceRecord(row("recover"), "first")
            raise RuntimeError("source disconnected")

    with pytest.raises(RuntimeError, match="source disconnected"):
        runner.run(InterruptedSource([]), "test", SPEC, mode="incremental")
    assert watermarks.cursor is None
    assert tracker.finishes[-1]["args"][1] == "failed"

    retried = runner.run(ListSource([row("recover")]), "test", SPEC, mode="incremental")
    assert retried["status"] == "succeeded"
    assert retried["records_skipped"] == 1
    assert watermarks.cursor["key"] == "recover"
    engine.dispose()


def test_record_validation_rejects_invalid_timestamp() -> None:
    with pytest.raises(RecordValidationError, match="updated_at"):
        validate_record({"id": "x", "name": "Ada", "updated_at": "not-a-date"}, SPEC)
