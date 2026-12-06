"""CDC health reporting feeds the shared observability history."""

from streaming import monitoring


class FakeConnection:
    def __init__(self) -> None:
        self.statements = []

    def __enter__(self):
        return self

    def __exit__(self, _type, _value, _traceback):
        return False

    def execute(self, statement, params):
        self.statements.append((str(statement), params))


class FakeEngine:
    def __init__(self) -> None:
        self.connection = FakeConnection()

    def begin(self):
        return self.connection


def test_cdc_health_persists_metrics_and_warns_on_consumer_lag(monkeypatch) -> None:
    engine = FakeEngine()
    notified = []
    monkeypatch.setattr(
        monitoring,
        "_check_connector",
        lambda: {
            "name": "dataops-postgres-source",
            "available": True,
            "status": "ok",
            "connector_state": "RUNNING",
            "task_states": ["RUNNING"],
        },
    )
    monkeypatch.setattr(
        monitoring,
        "_check_broker",
        lambda: {"available": True, "status": "ok", "topics_missing": []},
    )
    monkeypatch.setattr(
        monitoring,
        "_check_consumer",
        lambda _engine: {"status": "running", "events_processed": 4},
    )
    monkeypatch.setattr(
        monitoring, "_consumer_lag", lambda: {"lag": 2, "partitions": 3}
    )
    monkeypatch.setattr(monitoring, "notify", notified.append)

    result = monitoring.check_cdc_health(engine)

    assert result["status"] == "warning"
    assert result["lag"]["lag"] == 2
    assert len(engine.connection.statements) == 6
    assert engine.connection.statements[-1][1]["name"] == "dataops-postgres-source"
    assert len(notified) == 1
    assert notified[0]["status"] == "warning"
