"""Pipeline observability persistence regression coverage."""

from contextlib import nullcontext
from typing import Any

from data_quality.engine.pipeline_monitor import monitor_pipeline


class FakeResult:
    def __init__(self, row: dict[str, Any]) -> None:
        self.row = row

    def mappings(self) -> "FakeResult":
        return self

    def one(self) -> dict[str, Any]:
        return self.row


class FakeConnection:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def execute(
        self, statement: Any, _params: dict[str, Any] | None = None
    ) -> FakeResult:
        sql = str(statement)
        self.statements.append(sql)
        if "SELECT count(*) AS attempts" in sql:
            return FakeResult(
                {
                    "attempts": 0,
                    "failed": 0,
                    "succeeded": 0,
                    "long_running": 0,
                    "retries": 0,
                    "max_duration_seconds": 0,
                    "last_successful_at": None,
                }
            )
        return FakeResult({})


class FakeEngine:
    def __init__(self) -> None:
        self.connection = FakeConnection()

    def connect(self) -> Any:
        return nullcontext(self.connection)

    def begin(self) -> Any:
        return nullcontext(self.connection)


def test_pipeline_monitor_persists_without_dataset_schema_snapshot() -> None:
    engine = FakeEngine()

    result = monitor_pipeline(engine, pipeline_execution_ref="run-123")  # type: ignore[arg-type]

    sql = "\n".join(engine.connection.statements)
    assert result["status"] == "passed"
    assert "INSERT INTO dataops.quality_check_runs" in sql
    assert sql.count("INSERT INTO dataops.dataset_observations") == 3
    assert "INSERT INTO dataops.dataset_schema_snapshots" not in sql
