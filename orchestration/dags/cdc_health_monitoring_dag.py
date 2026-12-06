"""On-demand CDC connector, broker, consumer, and lag health check."""

from orchestration.config.default_args import configured_schedule
from orchestration.dags._common import make_dag, task

with make_dag(
    "cdc_health_monitoring",
    "Inspect Kafka, Debezium, consumer heartbeat, and consumer lag.",
    configured_schedule("CDC_HEALTH_SCHEDULE", "none"),
) as dag:
    cdc_health = task("inspect_cdc_health", "cdc_health", retries=0)
