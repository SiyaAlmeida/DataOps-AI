"""API contract tests with mocked database and external-service dependencies."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from backend.app import security
from backend.app.api.dependencies import current_user
from backend.app.database import get_connection
from backend.app.main import app
from backend.app.services import airflow_service


class FakeResult:
    def __init__(self, rows=None, scalar=0, row=None):
        self.rows = rows or []
        self.scalar = scalar
        self.row = row

    def mappings(self):
        return self

    def all(self):
        return self.rows

    def one(self):
        return self.row or {}

    def one_or_none(self):
        return self.row

    def scalar_one(self):
        return self.scalar

    def scalar_one_or_none(self):
        return self.scalar


class FakeConnection:
    def __init__(self):
        self.calls = []

    def execute(self, query, params=None):
        self.calls.append((str(query), params or {}))
        return FakeResult()

    def exec_driver_sql(self, query):
        self.calls.append((query, {}))
        if "total_datasets" in query:
            return FakeResult(
                row={
                    "total_datasets": 8,
                    "total_pipelines": 2,
                    "successful_pipeline_runs": 6,
                    "failed_pipeline_runs": 2,
                    "running_pipeline_runs": 1,
                    "ingestion_batches": 4,
                    "records_ingested": 123,
                    "records_processed": 111,
                    "quality_checks": 9,
                    "failed_quality_checks": 1,
                    "open_issues": 3,
                    "active_cdc_connectors": 1,
                    "last_successful_pipeline_at": datetime.now(UTC),
                    "total_pipeline_runs": 8,
                }
            )
        if "count(*)" in query:
            return FakeResult(scalar=5)
        return FakeResult(row={"record_count": 5, "last_updated": None})


def install_user(role="viewer"):
    app.dependency_overrides[current_user] = lambda: {
        "username": "test-user",
        "role": role,
    }


@pytest.fixture(autouse=True)
def clear_overrides():
    app.dependency_overrides.clear()
    yield
    app.dependency_overrides.clear()


def test_health_and_swagger_are_available_without_infrastructure() -> None:
    with TestClient(app) as client:
        assert client.get("/docs").status_code == 200
        response = client.get("/health", headers={"X-Request-ID": "phase9-test"})
        assert response.status_code == 200
        assert response.headers["X-Request-ID"] == "phase9-test"
        assert response.json()["database"]["status"] in {"connected", "disconnected"}


def test_protected_api_requires_bearer_authentication() -> None:
    with TestClient(app) as client:
        response = client.get("/api/v1/overview")
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "http_error"


def test_login_issues_jwt_and_me_returns_role(monkeypatch) -> None:
    password = "correct horse battery staple"
    settings = SimpleNamespace(
        api_secret_key="s" * 48,
        api_access_token_minutes=30,
        api_users_json=json.dumps(
            {
                "admin": {
                    "password_hash": security.hash_password(password),
                    "role": "admin",
                }
            }
        ),
    )
    monkeypatch.setattr(security, "get_settings", lambda: settings)
    monkeypatch.setattr(
        "backend.app.api.v1.endpoints.auth.get_settings", lambda: settings
    )
    with TestClient(app) as client:
        login = client.post(
            "/api/v1/auth/token", json={"username": "admin", "password": password}
        )
        assert login.status_code == 200
        token = login.json()["access_token"]
        identity = client.get(
            "/api/v1/auth/me", headers={"Authorization": f"Bearer {token}"}
        )
    assert identity.status_code == 200
    assert identity.json() == {"username": "admin", "role": "admin"}


def test_dashboard_uses_database_aggregates_and_pagination(monkeypatch) -> None:
    connection = FakeConnection()
    app.dependency_overrides[get_connection] = lambda: connection
    install_user()
    with TestClient(app) as client:
        response = client.get("/api/v1/overview")
        list_response = client.get("/api/v1/pipelines?limit=10&offset=20")
    assert response.status_code == 200
    assert response.json()["records_ingested"] == 123
    assert response.json()["pipeline_success_rate_pct"] == 75
    assert list_response.json() == {"items": [], "total": 0, "limit": 10, "offset": 20}
    assert any("LIMIT :limit OFFSET :offset" in query for query, _ in connection.calls)


def test_dataset_ingestion_quality_observability_and_issue_groups(monkeypatch) -> None:
    connection = FakeConnection()
    app.dependency_overrides[get_connection] = lambda: connection
    install_user()
    with TestClient(app) as client:
        dataset = client.get("/api/v1/datasets/customers")
        sources = client.get("/api/v1/ingestion/sources?limit=3")
        batches = client.get("/api/v1/ingestion/batches?status=failed")
        rules = client.get("/api/v1/quality/rules?dataset=customers")
        checks = client.get("/api/v1/quality/checks?limit=5")
        observations = client.get("/api/v1/observability/observations?limit=5")
        freshness = client.get("/api/v1/observability/freshness")
        issues = client.get("/api/v1/issues?status=open")
    assert dataset.status_code == 200 and dataset.json()["record_count"] == 5
    for response in (sources, batches, checks, observations, issues):
        assert response.status_code == 200
        assert response.json()["total"] == 0
    assert rules.status_code == 200 and rules.json()["total"] > 0
    assert freshness.status_code == 200 and freshness.json() == []


def test_invalid_dataset_filter_returns_consistent_validation_error() -> None:
    install_user("admin")
    connection = FakeConnection()
    app.dependency_overrides[get_connection] = lambda: connection
    with TestClient(app) as client:
        response = client.get("/api/v1/quality/checks?dataset=bad-input&layer=source")
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"


def test_viewer_cannot_trigger_dags_or_update_issues() -> None:
    install_user("viewer")
    with TestClient(app) as client:
        trigger = client.post("/api/v1/airflow/dags/source_ingestion/runs", json={})
        update = client.patch(
            "/api/v1/issues/00000000-0000-0000-0000-000000000001",
            json={"status": "resolved"},
        )
    assert trigger.status_code == 403
    assert update.status_code == 403


def test_airflow_and_cdc_groups_report_external_service_status(monkeypatch) -> None:
    connection = FakeConnection()
    app.dependency_overrides[get_connection] = lambda: connection
    install_user()
    monkeypatch.setattr(
        airflow_service.AirflowClient,
        "list_dags",
        lambda *_args, **_kwargs: {"dags": [], "total_entries": 0},
    )
    with TestClient(app) as client:
        airflow = client.get("/api/v1/airflow/dags")
        consumer = client.get("/api/v1/cdc/consumer")
        topics = client.get("/api/v1/cdc/topics")
        lineage = client.get("/api/v1/lineage?dataset=customers")
    assert airflow.status_code == 200 and airflow.json()["total_entries"] == 0
    assert consumer.status_code == 200 and consumer.json()["status"] == "not_started"
    assert topics.status_code == 200
    assert topics.json()["status"] in {"available", "unavailable"}
    assert lineage.status_code == 200 and lineage.json()["edges"] == []


def test_airflow_trigger_rejects_non_allowlisted_dag_without_calling_service() -> None:
    install_user("admin")
    with TestClient(app) as client:
        response = client.post("/api/v1/airflow/dags/unsafe/runs", json={})
    assert response.status_code == 404


def test_admin_airflow_trigger_routes_to_existing_service(monkeypatch) -> None:
    install_user("admin")
    calls = []

    def trigger(_self, dag_id, conf):
        calls.append((dag_id, conf))
        return {"dag_run_id": "manual__test", "state": "queued"}

    monkeypatch.setattr(airflow_service.AirflowClient, "trigger", trigger)
    with TestClient(app) as client:
        response = client.post(
            "/api/v1/airflow/dags/source_ingestion/runs",
            json={
                "source": "postgres",
                "dataset": "orders",
                "mode": "incremental",
                "lookback_seconds": 5,
            },
        )
    assert response.status_code == 202
    assert calls == [
        (
            "source_ingestion",
            {
                "source": "postgres",
                "dataset": "orders",
                "mode": "incremental",
                "lookback_seconds": 5,
            },
        )
    ]


def test_airflow_unavailability_is_reported_as_503(monkeypatch) -> None:
    install_user("admin")

    def unavailable(*_args, **_kwargs):
        raise airflow_service.IntegrationUnavailable("airflow", "offline")

    monkeypatch.setattr(airflow_service.AirflowClient, "trigger", unavailable)
    with TestClient(app) as client:
        response = client.post("/api/v1/airflow/dags/full_data_pipeline/runs", json={})
    assert response.status_code == 503
    assert response.json()["error"]["details"] == {
        "service": "airflow",
        "status": "unavailable",
    }


def test_database_failure_uses_sanitized_service_error() -> None:
    class BrokenConnection:
        def execute(self, *_args, **_kwargs):
            raise OperationalError(
                "SELECT ...", {}, RuntimeError("private connection detail")
            )

    app.dependency_overrides[get_connection] = lambda: BrokenConnection()
    install_user()
    with TestClient(app) as client:
        response = client.get("/api/v1/pipelines")
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "database_unavailable"
    assert "private connection detail" not in response.text


def test_admin_issue_update_returns_persisted_status(monkeypatch):
    from backend.app.api.v1.endpoints import issues

    install_user("admin")
    updated = []

    def update(_self, issue_id, new_status, notes):
        updated.append((str(issue_id), new_status, notes))

    monkeypatch.setattr(issues.QualityRepository, "update_issue", update)
    with TestClient(app) as client:
        response = client.patch(
            "/api/v1/issues/00000000-0000-0000-0000-000000000001",
            json={"status": "resolved", "notes": "Validated and fixed."},
        )
    assert response.status_code == 200
    assert response.json()["status"] == "resolved"
    assert updated[0][1:] == ("resolved", "Validated and fixed.")


def test_issue_transition_conflict_is_a_409(monkeypatch):
    from backend.app.api.v1.endpoints import issues

    install_user("admin")

    def invalid_transition(*_args, **_kwargs):
        raise ValueError("Cannot change issue status from 'resolved' to 'ignored'.")

    monkeypatch.setattr(issues.QualityRepository, "update_issue", invalid_transition)
    with TestClient(app) as client:
        response = client.patch(
            "/api/v1/issues/00000000-0000-0000-0000-000000000001",
            json={"status": "ignored"},
        )
    assert response.status_code == 409
