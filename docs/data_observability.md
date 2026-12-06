# Data Observability

## Signals and history

The observability engine uses deterministic metrics—no ML or anomaly model:

- **Freshness:** age of the latest usable record timestamp (`silver_transformed_at`, `ingested_at`, `updated_at`, `created_at`, then `ordered_at`) compared with `QUALITY_FRESHNESS_MAX_AGE_SECONDS` (default seven days). A missing timestamp on a nonempty dataset is reported as stale.
- **Volume:** current row count vs. the previous quality observation for the same dataset/layer. Absolute change percentage is compared with `QUALITY_VOLUME_WARNING_PCT` and `QUALITY_VOLUME_FAILURE_PCT` (defaults 50% and 80%).
- **Schema:** canonical column/type fingerprints are compared with the previous snapshot. New/removed fields and changed types are retained in the result and issue detail. Schema changes warn by default; `QUALITY_SCHEMA_CHANGE_BLOCKING=true` makes them high-severity failures.
- **Pipeline:** the scheduled monitor aggregates actual `dataops.airflow_task_executions` for a configurable lookback, including success/failure counts, retries, max duration, last successful task completion, and running tasks beyond the long-task threshold. `OBS_PIPELINE_FAILURE_RATE_PCT`, `OBS_PIPELINE_LOOKBACK_HOURS`, and `OBS_PIPELINE_LONG_TASK_SECONDS` define the explicit limits.

Every check execution persists metrics in `dataops.dataset_observations`; schema versions are kept in `dataops.dataset_schema_snapshots`. No previous volume/schema observation means a baseline is established rather than reported as a change. Comparisons are transparent and can be queried historically:

```sql
SELECT dataset_name, layer, metric_name, metric_value, status, observed_at, details
FROM dataops.dataset_observations
ORDER BY observed_at DESC
LIMIT 100;

SELECT dataset_name, layer, captured_at, schema_fingerprint, schema_definition
FROM dataops.dataset_schema_snapshots
ORDER BY captured_at DESC
LIMIT 30;

SELECT dag_id, task_id, status, retry_count, duration_seconds, started_at, finished_at
FROM dataops.airflow_task_executions
ORDER BY started_at DESC
LIMIT 100;
```

## Alert delivery

Important severity/status combinations are logged and can optionally be sent to a webhook (`QUALITY_WEBHOOK_URL`) or SMTP. SMTP uses `QUALITY_SMTP_HOST`, `QUALITY_SMTP_PORT`, `QUALITY_SMTP_USER`, `QUALITY_SMTP_PASSWORD`, `QUALITY_SMTP_FROM`, `QUALITY_SMTP_TO`, and `QUALITY_SMTP_STARTTLS`. If neither channel is configured, local runs log the alert and continue. If a configured delivery fails, the error is surfaced; it is not represented as a successful notification.

Set secrets only in the untracked `.env`, not in YAML or source files. `QUALITY_ALERT_SEVERITIES` controls regular rule alerts (default `critical,high`); freshness/schema alerts are always surfaced when they fail/change. The pipeline health scan also sends warnings when it observes retries or failures.

## Run and tune

```powershell
Copy-Item .env.example .env
# Set thresholds in .env; restart Airflow after editing environment values.
python -m scripts.init_database
python -m data_quality.run --dataset customers --layer source
docker compose --profile airflow up -d --build
docker compose exec airflow-webserver airflow dags trigger pipeline_health_monitoring
```

Threshold examples:

```text
QUALITY_FRESHNESS_MAX_AGE_SECONDS=86400
QUALITY_VOLUME_WARNING_PCT=25
QUALITY_VOLUME_FAILURE_PCT=60
QUALITY_SCHEMA_CHANGE_BLOCKING=false
OBS_PIPELINE_LOOKBACK_HOURS=24
OBS_PIPELINE_FAILURE_RATE_PCT=5
OBS_PIPELINE_LONG_TASK_SECONDS=3600
```

Run the health monitor on a small development machine only when Airflow is needed. It reads actual task metadata and does not synthesize success/failure events.
