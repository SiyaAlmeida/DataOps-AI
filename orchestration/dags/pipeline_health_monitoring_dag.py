"""Periodically report observed Airflow failures and overdue scheduled runs."""

from orchestration.config.default_args import configured_schedule
from orchestration.dags._common import make_dag, task

with make_dag(
    "pipeline_health_monitoring",
    "Inspect Airflow execution metadata and persist observed health events.",
    configured_schedule("AIRFLOW_HEALTH_SCHEDULE", "*/15 * * * *"),
) as dag:
    health_scan = task("inspect_pipeline_health", "health_monitor", retries=0)
    observability_scan = task(
        "quality_pipeline_observability", "pipeline_observability", retries=0
    )
    health_scan >> observability_scan
