"""Safe client for the existing Airflow REST API."""

from typing import Any
from urllib.parse import quote

import httpx

from backend.app.config import get_settings

ALLOWED_DAGS = {
    "source_ingestion",
    "bronze_ingestion",
    "bronze_to_silver",
    "silver_to_gold",
    "full_data_pipeline",
    "pipeline_health_monitoring",
    "cdc_health_monitoring",
}


class IntegrationUnavailable(RuntimeError):
    def __init__(self, service: str, detail: str) -> None:
        super().__init__(detail)
        self.service = service


class IntegrationRequestError(RuntimeError):
    def __init__(self, service: str, status_code: int) -> None:
        super().__init__(f"{service} rejected the request with HTTP {status_code}.")
        self.service = service
        self.status_code = status_code


class AirflowClient:
    def __init__(self) -> None:
        settings = get_settings()
        self.base_url = (settings.airflow_api_url or "http://localhost:8080").rstrip(
            "/"
        )
        self.auth = (
            (settings.airflow_api_username, settings.airflow_api_password)
            if settings.airflow_api_username and settings.airflow_api_password
            else None
        )

    def request(
        self, method: str, path: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        try:
            response = httpx.request(
                method,
                f"{self.base_url}/api/v1/{path.lstrip('/')}",
                json=payload,
                auth=self.auth,
                timeout=10,
            )
        except httpx.HTTPError as exc:
            raise IntegrationUnavailable("airflow", type(exc).__name__) from exc
        if response.status_code >= 500 or response.status_code in {401, 403}:
            raise IntegrationUnavailable(
                "airflow", f"Airflow returned HTTP {response.status_code}."
            )
        if response.status_code == 404:
            raise ValueError(f"Airflow returned HTTP {response.status_code}.")
        if response.is_error:
            raise IntegrationRequestError("airflow", response.status_code)
        try:
            body = response.json()
        except ValueError:
            return {"status": "ok", "body": response.text}
        return body if isinstance(body, dict) else {"items": body}

    def service_health(self) -> dict[str, Any]:
        try:
            response = httpx.get(f"{self.base_url}/health", auth=self.auth, timeout=10)
        except httpx.HTTPError as exc:
            raise IntegrationUnavailable("airflow", type(exc).__name__) from exc
        if response.is_error:
            raise IntegrationUnavailable(
                "airflow", f"Airflow health returned HTTP {response.status_code}."
            )
        try:
            body = response.json()
        except ValueError:
            return {"status": "unknown", "detail": "Airflow returned non-JSON health."}
        return body if isinstance(body, dict) else {"status": "unknown"}

    def list_dags(self, limit: int = 100, offset: int = 0) -> dict[str, Any]:
        return self.request("GET", f"dags?limit={limit}&offset={offset}")

    def dag(self, dag_id: str) -> dict[str, Any]:
        return self.request("GET", f"dags/{quote(dag_id, safe='')}")

    def dag_runs(self, dag_id: str, limit: int, offset: int) -> dict[str, Any]:
        return self.request(
            "GET",
            f"dags/{quote(dag_id, safe='')}/dagRuns?limit={limit}&offset={offset}",
        )

    def tasks(self, dag_id: str, run_id: str) -> dict[str, Any]:
        return self.request(
            "GET",
            f"dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}/taskInstances",
        )

    def trigger(self, dag_id: str, conf: dict[str, Any]) -> dict[str, Any]:
        if dag_id not in ALLOWED_DAGS:
            raise ValueError("DAG is not in the API trigger allowlist.")
        return self.request(
            "POST",
            f"dags/{quote(dag_id, safe='')}/dagRuns",
            {"conf": conf},
        )
