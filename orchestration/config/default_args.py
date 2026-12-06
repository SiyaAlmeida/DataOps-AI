"""Shared Airflow retry and timeout policy."""

import os
from datetime import timedelta
from typing import Any


def default_args(retries: int | None = None) -> dict[str, Any]:
    """Keep transient retries bounded and protect the local scheduler from hung work."""
    return {
        "owner": "dataops",
        "depends_on_past": False,
        "retries": int(os.getenv("AIRFLOW_TASK_RETRIES", "2")) if retries is None else retries,
        "retry_delay": timedelta(seconds=int(os.getenv("AIRFLOW_RETRY_DELAY_SECONDS", "60"))),
        "execution_timeout": timedelta(
            minutes=int(os.getenv("AIRFLOW_TASK_TIMEOUT_MINUTES", "60"))
        ),
    }


def configured_schedule(name: str, default: str | None = None) -> str | None:
    schedule = os.getenv(name, default)
    if schedule is None or schedule.strip().lower() in {"", "none", "manual"}:
        return None
    return schedule
