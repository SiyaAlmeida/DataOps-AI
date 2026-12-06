"""Unit tests for reusable orchestration task adapters."""

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest

from orchestration.tasks import pipeline_tasks


class FakeTracker:
    def __init__(self, _engine) -> None:
        self.started = []
        self.finished = []

    def start(self, context, dataset, batch_id):
        self.started.append((context, dataset, batch_id))
        return uuid4(), datetime.now(UTC)

    def finish(self, *args, **kwargs):
        self.finished.append((args, kwargs))


def task_context(params=None):
    return {
        "dag": SimpleNamespace(dag_id="test_dag"),
        "dag_run": SimpleNamespace(run_id="manual__test", conf={}),
        "task": SimpleNamespace(task_id="test_task"),
        "ti": SimpleNamespace(try_number=1),
        "logical_date": datetime(2026, 12, 1, tzinfo=UTC),
        "data_interval_start": datetime(2026, 12, 1, tzinfo=UTC),
        "data_interval_end": datetime(2026, 12, 2, tzinfo=UTC),
        "params": params or {},
    }


def patch_tracker(monkeypatch):
    tracker = FakeTracker(None)
    monkeypatch.setattr(pipeline_tasks, "_app_engine", lambda: object())
    monkeypatch.setattr(pipeline_tasks, "TaskExecutionTracker", lambda _engine: tracker)
    return tracker


def test_complete_task_persists_success(monkeypatch) -> None:
    tracker = patch_tracker(monkeypatch)
    context = task_context()

    result = pipeline_tasks.run_task(action="complete", **context)

    assert result == {
        "status": "succeeded",
        "dag_id": "test_dag",
        "dag_run_id": "manual__test",
    }
    assert tracker.finished[0][0][2] == "succeeded"


def test_unknown_action_is_recorded_as_failed(monkeypatch) -> None:
    tracker = patch_tracker(monkeypatch)

    with pytest.raises(
        pipeline_tasks.PermanentTaskError, match="Unknown orchestration task"
    ):
        pipeline_tasks.run_task(action="unknown", **task_context())

    assert tracker.finished[0][0][2] == "failed"
    assert "PermanentTaskError" in tracker.finished[0][1]["error"]


def test_file_source_check_requires_existing_file(monkeypatch, tmp_path) -> None:
    patch_tracker(monkeypatch)
    context = task_context(
        {"source": "csv", "dataset": "customers", "path": str(tmp_path / "missing.csv")}
    )

    with pytest.raises(pipeline_tasks.PermanentTaskError, match="does not exist"):
        pipeline_tasks.run_task(action="source_check", **context)


def test_file_source_check_accepts_existing_file(tmp_path) -> None:
    path = tmp_path / "customers.csv"
    path.write_text("id,email\n", encoding="utf-8")
    result = pipeline_tasks._check_source(
        {"source": "csv", "dataset": "customers", "path": str(path)}
    )

    assert result["available"] is True
    assert result["path"] == str(path.resolve())


def test_bronze_validation_compares_real_parquet_record_count(monkeypatch) -> None:
    class Store:
        def list_parquet(self, layer, dataset):
            assert layer == "bronze"
            assert dataset == "orders"
            return [
                "bronze/orders/ingestion_date=2026-12-01/batch_id=abc/part-00000.parquet"
            ]

        def read_records(self, _path):
            return [{"id": "one"}, {"id": "two"}]

    monkeypatch.setattr(pipeline_tasks, "_storage", lambda: Store())
    assert pipeline_tasks._validate_bronze("orders", "abc", 2)["records"] == 2
    with pytest.raises(RuntimeError, match="contains 2 records"):
        pipeline_tasks._validate_bronze("orders", "abc", 3)


def test_airflow_retry_key_is_stable_for_same_dag_run() -> None:
    first = pipeline_tasks.stable_batch_id("test_dag", "manual__test", "orders")
    retry = pipeline_tasks.stable_batch_id("test_dag", "manual__test", "orders")
    new_run = pipeline_tasks.stable_batch_id("test_dag", "manual__next", "orders")
    assert first == retry
    assert first != new_run


def test_quality_check_can_be_disabled_for_a_dag_run(monkeypatch) -> None:
    tracker = patch_tracker(monkeypatch)
    result = pipeline_tasks.run_task(
        action="quality_check",
        quality_layer="bronze",
        **task_context({"quality_enabled": False, "dataset": "orders"}),
    )

    assert result == {"status": "disabled", "layer": "bronze"}
    assert tracker.finished[0][0][2] == "succeeded"


def test_quality_airflow_adapter_receives_batch_and_dag_run_reference(
    monkeypatch,
) -> None:
    from data_quality.integrations import airflow_quality

    tracker = patch_tracker(monkeypatch)
    batch_id = uuid4()
    received = {}

    def fake_quality_check(engine, layer, dataset, batch_id=None, **kwargs):
        received.update(
            engine=engine,
            layer=layer,
            dataset=dataset,
            batch_id=batch_id,
            **kwargs,
        )
        return {"run_id": "quality-run", "status": "passed", "records_evaluated": 1}

    monkeypatch.setattr(airflow_quality, "run_quality_check", fake_quality_check)
    result = pipeline_tasks.run_task(
        action="quality_check",
        quality_layer="silver",
        batch_id=str(batch_id),
        **task_context({"quality_enabled": True, "dataset": "orders"}),
    )

    assert result["status"] == "passed"
    assert received["layer"] == "silver"
    assert received["dataset"] == "orders"
    assert received["batch_id"] == batch_id
    assert received["pipeline_execution_ref"] == "test_dag:manual__test"
    assert tracker.finished[0][0][2] == "succeeded"
