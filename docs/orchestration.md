# Apache Airflow Orchestration

## Architecture and runtime

Airflow 2.10.5 runs with Python 3.12 and `LocalExecutor`, limited to two parallel tasks/runs for a local 16 GB machine. Docker Compose places the Airflow webserver and scheduler behind the optional `airflow` profile. The Airflow metadata database is the independent `airflow-postgres` service; the application PostgreSQL database remains the target for source data, the warehouse, task-attempt records, and health findings.

The DAGs import small task adapters from `orchestration.tasks`. They call the existing `IngestionRunner`, PySpark Bronze-to-Silver job, dbt run/test commands, and `ParquetObjectStore`; the preserved Python Silver/Gold path remains available separately. They pass identifiers and compact counts through XCom, never row payloads. Ingestion already writes Bronze in the same source batch; Airflow validates that committed output rather than writing a second copy. Quality checks run after Bronze, Silver, and dbt, and the health DAG also stores observability metrics.

```mermaid
flowchart LR
    S[Source availability] --> I[IngestionRunner]
    I --> B[Bronze Parquet batch]
    B --> V[Ingestion and Bronze validation]
    V --> BQ[Bronze quality gate]
    BQ --> SI[PySpark Bronze to Silver]
    SI --> SV[Silver Parquet and rejects]
    SV --> SQ[Silver quality gate]
    SQ --> G[dbt run and tests]
    G --> GP[dbt Gold marts]
    GP --> GQ[Gold quality gate]
    I --> META[Application task and ingestion metadata]
    SI --> META
    G --> META
    BQ --> META
    SQ --> META
    GQ --> META
    AIR[Airflow scheduler and LocalExecutor] -. orchestrates .-> S
    AIR -. orchestrates .-> I
    AIR -. orchestrates .-> SI
    AIR -. orchestrates .-> G
```

## DAGs and dependencies

| DAG ID | Purpose | Default schedule |
|---|---|---|
| `source_ingestion` | Availability check, one configured full/incremental ingestion, metadata validation, Bronze availability and row-count validation | Manual; configurable with `AIRFLOW_SOURCE_INGESTION_SCHEDULE` |
| `bronze_ingestion` | Find the latest successful/partial batch for a selected dataset and verify its Bronze objects | Manual |
| `bronze_to_silver` | Find Bronze input, run existing incremental Silver processing and inspect Parquet outputs | Manual |
| `silver_to_gold` | Verify Silver input, rebuild the Gold snapshot and verify PostgreSQL warehouse tables | Manual |
| `full_data_pipeline` | End-to-end workflow with a validation gate at every layer | Daily at 02:00; configurable with `AIRFLOW_FULL_PIPELINE_SCHEDULE` |
| `pipeline_health_monitoring` | Query actual Airflow runs/tasks and application runs for failures, retries, stale work, long tasks and overdue scheduled runs; summarize reliability metrics | Every 15 minutes; configurable with `AIRFLOW_HEALTH_SCHEDULE` |
| `cdc_health_monitoring` | Check Debezium connector/task status, configured Kafka topics, CDC consumer heartbeat and lag; persist observations to existing data quality/observability history | Manual; configurable with `CDC_HEALTH_SCHEDULE` (default `none`) |

The end-to-end DAG is intentionally linear: a failed validation blocks every downstream transformation.

The Phase 8 CDC consumer runs as a standalone `cdc-consumer` service and is never started by an Airflow task. The CDC health DAG is additive and optional; it requires the `cdc` profile services and the Phase 8 database migration. It records monitoring outcomes but does not stop or create the consumer. Batch DAGs remain unchanged.

```mermaid
flowchart TD
    A[Source availability check] --> B[Data ingestion]
    B --> C[Ingestion validation]
    C --> D[Bronze storage check]
    D --> E[Bronze validation]
    E --> EQ[Bronze quality]
    EQ --> F[PySpark Silver transformation]
    F --> G[Silver validation]
    G --> GQ[Silver quality]
    GQ --> H[dbt run]
    H --> T[dbt tests and result collection]
    T --> I[Gold validation]
    I --> IQ[Gold quality]
    IQ --> J[Pipeline completion]
```

Source and transformation-only DAGs are manual by default to avoid duplicate ingestion or competing snapshots. The scheduled full pipeline is the normal automated entry point. Cron schedules use Airflow's configured timezone (UTC by default); task metadata includes the Airflow logical date and data interval. Watermark-based source extraction remains authoritative rather than substituting wall-clock time for the data interval.

## Configuration and manual runs

Copy `.env.example` to `.env`, change local passwords, and set `MEDALLION_STORAGE_BACKEND=local` or `minio`. The Compose file creates a persistent Fernet key in the named `dataops_airflow_secrets` volume if `AIRFLOW_FERNET_KEY` is blank. If using MinIO, set its credentials and enable the `storage` profile along with Airflow.

Windows PowerShell, from the project root:

```powershell
Copy-Item .env.example .env
# Edit .env and set local passwords before starting services.

# Start the application DB and apply application schema migrations, including 006.
docker compose up -d postgres
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
python -m scripts.init_database

# Start Airflow's separate PostgreSQL metadata DB, scheduler and UI.
docker compose --profile airflow up -d --build

# If MEDALLION_STORAGE_BACKEND=minio:
docker compose --profile airflow --profile storage up -d --build

# Confirm services and parsed DAGs.
docker compose ps
docker compose exec airflow-webserver airflow dags list
docker compose exec airflow-webserver airflow dags list-import-errors
```

Open `http://localhost:8080` and sign in with `AIRFLOW_ADMIN_USERNAME` and `AIRFLOW_ADMIN_PASSWORD` from `.env` (defaults are for local development only). The UI exposes DAG graphs, task logs, retries, history and manual trigger forms.

For manual runs, pass source settings in the trigger form's JSON configuration. File sources require a path; PostgreSQL uses `INGEST_SOURCE_DATABASE_URL` if set or the application database otherwise; API settings can be supplied by environment variables or DAG run configuration.

```powershell
# Trigger a PostgreSQL incremental run through the full workflow.
docker compose exec airflow-webserver airflow dags trigger full_data_pipeline `
  --conf '{"source":"postgres","dataset":"orders","mode":"incremental"}'

# Disable the optional quality gates for one DAG run (not recommended for production).
docker compose exec airflow-webserver airflow dags trigger full_data_pipeline `
  --conf '{"source":"postgres","dataset":"orders","mode":"incremental","quality_enabled":false}'

# Trigger a CSV full load; the file must be visible inside the Airflow containers.
docker compose exec airflow-webserver airflow dags trigger source_ingestion `
  --conf '{"source":"csv","dataset":"customers","mode":"full","path":"/opt/airflow/project/storage/sample_data/customers.csv"}'

# Follow Airflow service logs.
docker compose logs -f airflow-scheduler airflow-webserver
```

Local file sources should be stored under the mounted project tree (for example `storage/sample_data`) so the same path exists inside the Airflow container. External PostgreSQL URLs must use a hostname reachable from Docker; use `postgres` for the Compose application database, not `localhost`.

## Retries, idempotency and failure behavior

- Source availability and output-validation gates have zero Airflow retries because missing files, unsupported datasets and mismatched output counts are permanent for that attempt. Ingestion and transformations use bounded retries for transient operational errors.
- Rejected source rows are recorded by ingestion and preserved in Bronze/Silver; their `partial` batch status is not converted into a fabricated success or discarded.
- An ingestion batch UUID is deterministic for `(dag_id, dag_run_id, dataset)`. Ingestion metadata and Bronze object keys therefore remain stable across Airflow retries. If an already-completed batch is retried, its persisted counts are returned rather than extracting the same interval again.
- Bronze writes are immutable. Rewriting the same key with the identical payload is a no-op; a different payload at an existing batch key raises an error instead of overwriting history.
- Existing source-table upserts, Silver lineage checks and deterministic Gold snapshot publication make transformation retries safe. Gold replaces its warehouse snapshot transactionally.
- Airflow's own database contains its scheduler/task state. `dataops.airflow_task_executions` records each actual application-level task attempt, duration, retry number, batch link, status and error. The health DAG records only findings it actually observes in `dataops.airflow_health_monitor_runs` and `dataops.airflow_health_events`.
- Quality gates persist every outcome before applying `QUALITY_BLOCKING_SEVERITIES` (default `critical`). `QUALITY_ENABLED=false` disables globally; the DAG-run `quality_enabled` boolean can disable the three full-pipeline checks for one run. Nonblocking warning/failure results remain queryable. Spark rejection lineage and dbt `run_results.json` are collected without repeating their validations.
- Quality checks carry the ingestion batch UUID and textual `dag_id:run_id` reference. XCom contains only the quality run ID, status, counts, and failed/warning rule IDs.
- Retry delay and limits are controlled by `AIRFLOW_TASK_RETRIES`, `AIRFLOW_RETRY_DELAY_SECONDS`, and `AIRFLOW_TASK_TIMEOUT_MINUTES`. The LocalExecutor and concurrency limits are intentionally conservative.

## Application metadata checks

After applying migrations through `006_data_quality_observability.sql`, inspect recent attempts, health events, quality outcomes, and issues in the application PostgreSQL database:

```sql
SELECT dag_id, dag_run_id, task_id, try_number, status, retry_count,
       dataset_name, batch_id, duration_seconds, records_processed, error_detail
FROM dataops.airflow_task_executions
ORDER BY started_at DESC
LIMIT 50;

SELECT check_type, severity, dag_id, dag_run_id, task_id, observed_at, details
FROM dataops.airflow_health_events
ORDER BY observed_at DESC
LIMIT 50;

SELECT id, dag_run_id, started_at, finished_at, status, events_found, error_detail
FROM dataops.airflow_health_monitor_runs
ORDER BY started_at DESC
LIMIT 20;

SELECT dataset_name, layer, status, records_evaluated, records_failed,
       started_at, pipeline_execution_ref
FROM dataops.quality_check_runs
ORDER BY started_at DESC
LIMIT 25;

SELECT dataset_name, layer, rule_key, severity, status, occurrence_count,
       first_seen_at, last_seen_at
FROM dataops.quality_issues
WHERE status IN ('open', 'acknowledged')
ORDER BY severity, last_seen_at DESC;
```

Run the local unit and DAG-structure tests with:

```powershell
python -m pytest data_quality\tests orchestration\tests processing\tests ingestion\tests backend\tests -q
```

DAG parsing tests run when the Airflow package is present; Compose's `airflow dags list-import-errors` provides the in-image parsing check.

## ARM64 image note

The pinned `apache/airflow:2.10.5-python3.12` image has a published `linux/arm64` manifest as well as AMD64 ([Docker Hub image details](https://hub.docker.com/layers/apache/airflow/2.10.5/images/sha256-c84dd753e94064d09186e14bd3a262fb1303e7cac2baf29af9a10113f4877ee1)). The Dockerfile does not force an architecture, allowing Docker to select the host platform. Verify the manifest and the built local image on the target machine with:

```powershell
docker buildx imagetools inspect apache/airflow:2.10.5-python3.12
docker image inspect dataops-airflow:2.10.5 --format '{{.Os}}/{{.Architecture}}'
```

The project environment used for this implementation had no Docker CLI, so the actual image build, service startup, Airflow UI, PostgreSQL connectivity and task execution require verification on a machine with Docker Desktop.
