"""Ingestion metadata SQL typing regression coverage."""

from contextlib import nullcontext
from typing import Any
from uuid import uuid4

from ingestion.metadata.ingestion_tracker import IngestionTracker


class FakeConnection:
    def __init__(self) -> None:
        self.executions: list[tuple[str, dict[str, Any]]] = []

    def execute(self, statement: Any, params: dict[str, Any]) -> None:
        self.executions.append((str(statement), params))


class FakeEngine:
    def __init__(self) -> None:
        self.connection = FakeConnection()

    def begin(self) -> Any:
        return nullcontext(self.connection)


def test_finish_casts_optional_watermarks_before_jsonb_build() -> None:
    engine = FakeEngine()
    tracker = IngestionTracker(engine)  # type: ignore[arg-type]
    ids = {
        "run_id": uuid4(),
        "batch_id": uuid4(),
    }

    tracker.finish(
        ids,
        "succeeded",
        extracted=0,
        inserted=0,
        updated=0,
        rejected=0,
        skipped=0,
        watermark_before=None,
        watermark_after=None,
    )

    run_sql, run_params = engine.connection.executions[0]
    assert "CAST(:before AS text)" in run_sql
    assert "CAST(:after AS text)" in run_sql
    assert run_params["before"] is None
    assert run_params["after"] is None
    assert len(engine.connection.executions) == 2
