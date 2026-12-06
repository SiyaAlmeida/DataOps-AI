"""Adapters collect existing Spark/dbt results without repeating expensive checks."""

from data_quality.integrations import airflow_quality
from data_quality.integrations.dbt_quality import _quality_result


def test_dbt_test_artifact_is_normalized_to_quality_result() -> None:
    result = _quality_result(
        {
            "unique_id": "test.dataops.unique_orders",
            "status": "fail",
            "failures": 3,
            "execution_time": 0.4,
            "node": {
                "name": "unique_orders",
                "config": {"severity": "warn"},
            },
        }
    )

    assert result.rule_type == "dbt_test"
    assert result.status == "warning"
    assert result.severity == "medium"
    assert result.records_failed == 3


def test_skipped_dbt_test_is_not_reported_as_a_failure() -> None:
    result = _quality_result(
        {
            "unique_id": "test.dataops.skipped_orders",
            "status": "skipped",
            "node": {
                "name": "skipped_orders",
                "config": {"severity": "error"},
            },
        }
    )

    assert result.status == "warning"
    assert result.records_failed == 0


def test_airflow_quality_gate_blocks_only_configured_severities(monkeypatch) -> None:
    class FakeEngine:
        def __init__(self, _repository):
            pass

        def run(self, *_args, **_kwargs):
            return {
                "run_id": "quality-run",
                "status": "failed",
                "records_evaluated": 1,
                "records_failed": 1,
                "results": [
                    {
                        "rule_key": "orders.noncritical",
                        "severity": "medium",
                        "status": "failed",
                    }
                ],
            }

    monkeypatch.setattr(airflow_quality, "QualityEngine", FakeEngine)
    monkeypatch.setattr(airflow_quality, "QualityRepository", lambda _engine: object())
    monkeypatch.setattr(
        airflow_quality, "load_related_records", lambda *_args: ([{}], {})
    )
    monkeypatch.setenv("QUALITY_ENABLED", "true")
    monkeypatch.setenv("QUALITY_BLOCKING_SEVERITIES", "critical")

    result = airflow_quality.run_quality_check(object(), "source", "orders")

    assert result["status"] == "failed"
    assert result["failed_rules"] == ["orders.noncritical"]
