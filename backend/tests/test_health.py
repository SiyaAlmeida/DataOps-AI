"""Foundational health check tests for the FastAPI backend."""

from fastapi.testclient import TestClient

from backend.app.main import app

client = TestClient(app)


def test_root_endpoint() -> None:
    response = client.get("/")
    assert response.status_code == 200
    payload = response.json()
    assert payload["service"] == "DataOps AI"
    assert payload["health"] == "/health"


def test_health_endpoint_structure() -> None:
    response = client.get("/health")
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] in {"healthy", "degraded"}
    assert payload["service"] == "DataOps AI"
    assert "version" in payload
    assert "timestamp" in payload
    assert payload["database"]["status"] in {"connected", "disconnected"}
