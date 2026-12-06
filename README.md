# DataOps AI — Intelligent Data Pipeline Monitoring & Data Quality Platform

DataOps AI is an industry-oriented **Data Engineering** platform designed to automate data ingestion, Medallion-architecture processing (`Bronze` -> `Silver` -> `Gold`), workflow orchestration, data quality validation, and pipeline observability for a simulated multi-source e-commerce organization.

> **Scope:** Pure Data Engineering, pipeline reliability, and data observability (no ML, LLMs, RAG, or Generative AI).

---

## Architecture Overview

DataOps AI is organized into 10 modular layers:

1. **Source Systems** (`ingestion/generators/`, `ingestion/sources/`, `streaming/`): E-commerce entities (`customers`, `orders`, `order_items`, `products`, `payments`, `inventory`, `shipments`, `returns`) from PostgreSQL, CSV, JSON, REST APIs, and optional Kafka/Debezium CDC.
2. **Data Ingestion** (`ingestion/loaders/`, `ingestion/watermark/`): Incremental watermark-based extraction into Bronze storage.
3. **Data Processing** (`processing/python/`, `processing/spark/`, `processing/dbt/`): Existing Python medallion processing plus optional PySpark Bronze-to-Silver workloads and dbt warehouse models.
4. **Data Lake & Warehouse** (`storage/`, `infrastructure/minio/`, `infrastructure/postgres/`): Parquet Medallion layers and PostgreSQL warehouse/metadata store.
5. **Workflow Orchestration** (`orchestration/`): Apache Airflow DAGs and plugins.
6. **Data Quality Engine** (`data_quality/`): Validation checks, profiling, cross-layer reconciliation, and anomaly detection.
7. **Data Observability Engine** (`data_quality/` + `backend/app/services/`): Freshness SLAs, schema drift tracking, volume anomalies, and pipeline telemetry.
8. **Backend API** (`backend/app/`): FastAPI + SQLAlchemy 2.0 + Pydantic v2 REST API.
9. **Frontend Monitoring Dashboard** (`frontend/`): React + Vite + TypeScript + Tailwind CSS + Recharts + Lucide UI.
10. **Infrastructure & DevOps** (`infrastructure/`, `docker-compose.yml`): Docker, Docker Compose, Pytest, and GitHub Actions.

See [docs/architecture.md](docs/architecture.md) for the full architecture and Mermaid diagram.
For a source-grounded explanation of the complete system, see the [Master Project Guide](docs/MASTER_PROJECT_GUIDE.md), [Database Guide](docs/database_guide.md), [Source File Inventory](docs/source_file_inventory.md), and [Project Learning Roadmap](docs/PROJECT_LEARNING_ROADMAP.md). Interview walkthroughs and implementation-based questions are in [Interview Preparation](docs/interview_preparation.md).
See [docs/orchestration.md](docs/orchestration.md) for Airflow setup, DAGs, scheduling, retries and execution verification.
See [docs/spark.md](docs/spark.md), [docs/dbt.md](docs/dbt.md), and [docs/spark_dbt_architecture.md](docs/spark_dbt_architecture.md) for Phase 6 setup and details.
See [docs/data_quality.md](docs/data_quality.md), [docs/data_observability.md](docs/data_observability.md), and [docs/quality_rules.md](docs/quality_rules.md) for Phase 7 rules, persistence, monitoring, and commands.
See [docs/kafka_setup.md](docs/kafka_setup.md), [docs/debezium_cdc.md](docs/debezium_cdc.md), [docs/cdc_architecture.md](docs/cdc_architecture.md), and [docs/cdc_operations.md](docs/cdc_operations.md) for Phase 8 CDC setup, design, operations, and verification.
See [docs/backend_architecture.md](docs/backend_architecture.md), [docs/api_reference.md](docs/api_reference.md), and [docs/api_setup.md](docs/api_setup.md) for Phase 9 API architecture, endpoint reference, authentication, and commands.

---

## Initial Setup (Phase 1 Foundation)

### Prerequisites (Windows / ARM64)
- **Python 3.12+**
- **Node.js 20+ & npm**
- **PostgreSQL 16** (local service or Docker Desktop)

### 1. Configure Environment Variables (PowerShell)
```powershell
Copy-Item .env.example .env
```
Edit `.env` if your local PostgreSQL credentials differ from the defaults.

### 2. Start PostgreSQL (Optional via Docker Desktop)
```powershell
docker compose up -d postgres
```

### 3. Setup & Run the Backend API
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r backend\requirements.txt -r requirements-dev.txt
uvicorn backend.app.main:app --reload --host 127.0.0.1 --port 8000
```

Verify the health endpoint:
```powershell
Invoke-RestMethod -Uri http://127.0.0.1:8000/health
```

Run backend tests:
```powershell
pytest backend\tests
```

### 4. Setup & Run the Frontend Dashboard
```powershell
cd frontend
npm ci
npm run dev
```

---

## Phase 2 — PostgreSQL Source Schema & Synthetic Data

The initial schema definition is [infrastructure/postgres/001_initial_schema.sql](infrastructure/postgres/001_initial_schema.sql).
It creates `source` for the eight e-commerce entities, `warehouse` as the reserved analytics namespace, and `dataops` for source/dataset/pipeline run, ingestion batch/watermark, and rejected-record metadata.
Foreign keys connect orders to customers, order items to orders/products, payments and shipments to orders, inventory to products, and returns to order items. Constraints validate money, quantities, statuses, and timestamps.

The reusable Faker generator creates FK-consistent clean datasets; the PostgreSQL loader inserts/upserts using bound parameters. Corruption batches are deliberately written as separate JSONL files under `storage\sample_data\corrupted` and are never inserted into clean source tables. No ETL, Airflow, or Kafka behavior is included.

After setting `.env` and starting PostgreSQL, run these commands from the project root:
```powershell
pip install -r backend\requirements.txt
python -m scripts.init_database
python -m scripts.generate_data --mode initial --customers 100 --products 50 --orders 250 --seed 42
python -m scripts.generate_data --mode incremental --orders 25 --seed 43
python -m scripts.generate_data --mode updates --count 10 --seed 44
python -m scripts.generate_data --mode corrupt --seed 45
python -m scripts.verify_database
pytest ingestion\tests backend\tests
```

`scripts\verify_database.py` prints the eight table counts, checks each source foreign-key relationship for orphans, and attempts an invalid order insert inside a savepoint that is rolled back.

Inspect counts and relationship integrity with `psql` (or any PostgreSQL client):
```sql
SELECT 'customers' AS table_name, count(*) FROM source.customers
UNION ALL SELECT 'products', count(*) FROM source.products
UNION ALL SELECT 'orders', count(*) FROM source.orders
UNION ALL SELECT 'order_items', count(*) FROM source.order_items
UNION ALL SELECT 'payments', count(*) FROM source.payments
UNION ALL SELECT 'inventory', count(*) FROM source.inventory
UNION ALL SELECT 'shipments', count(*) FROM source.shipments
UNION ALL SELECT 'returns', count(*) FROM source.returns;

SELECT count(*) AS orphan_orders
FROM source.orders o LEFT JOIN source.customers c ON c.id = o.customer_id
WHERE c.id IS NULL;

SELECT o.id, c.email, o.status, o.total_amount
FROM source.orders o JOIN source.customers c ON c.id = o.customer_id
ORDER BY o.ordered_at DESC LIMIT 10;
```

To confirm FK enforcement, attempt a child insert with a nonexistent customer UUID; PostgreSQL should reject it:
```sql
INSERT INTO source.orders
(id, customer_id, status, subtotal, tax_amount, shipping_amount, total_amount, ordered_at)
VALUES (gen_random_uuid(), gen_random_uuid(), 'pending', 0, 0, 0, 0, now());
```

---

## Phase 3 — Data Ingestion Engine

The ingestion engine reads CSV/JSON files, external PostgreSQL tables, and REST endpoints through reusable connectors in `ingestion\sources`. `ingestion\config\source_config.py` is the allowlisted mapping from dataset names to source-schema tables, column types, required fields, primary keys, and incremental cursor columns. Target credentials continue to come from the backend `.env` configuration; optional source database/API credentials are read from environment variables, never logged.

### Ingestion workflow

```mermaid
flowchart LR
    SRC[CSV / JSON / PostgreSQL / REST] --> CONN[Source connector]
    CONN --> VALID[Field and type validation]
    VALID -->|valid| UPSERT[Transactional idempotent upsert]
    VALID -->|invalid| REJECT[Rejected record with reason and source locator]
    UPSERT --> META[Batch and pipeline metadata]
    REJECT --> META
    META -->|all records processed| WM[Commit composite watermark]
    META -->|partial or failed| RETRY[Keep prior watermark for safe retry]
```

### Full and incremental execution

Full mode extracts all available rows and performs an upsert using the configured key; identical reruns are skipped rather than duplicated. Incremental mode uses `(watermark_column, primary_key)` as an ordered cursor so records sharing a timestamp are not lost. An optional lookback overlaps prior time, and upserts make that overlap safe. Watermarks advance atomically with successful batch metadata only when there are no rejected records. Partial/failed batches retain the previous cursor; already-written rows are safe to replay. Records are committed individually so a target constraint failure can be quarantined without discarding other valid rows.

### Connector behavior and error handling

- CSV streams in configured chunks, handles delimiter/encoding, header validation, and extra fields.
- JSON handles arrays and JSON Lines; malformed JSONL rows are quarantined individually.
- PostgreSQL streams ordered result pages and binds cursor values; SQL identifiers are restricted to safe configured identifiers.
- REST supports record/next links, page-number pagination, bearer auth from an environment variable, timeout, retry/backoff for transient errors and HTTP 429/5xx.
- Validation rejects missing/unknown columns and invalid UUID, numeric, boolean, and timestamp values. Database integrity errors are associated with their original payload and locator in `dataops.rejected_records`.
- `dataops.pipeline_runs` and `dataops.ingestion_batches` record start/end, row counters, execution status, errors, and watermark snapshots. A batch with record rejects is `partial`, not falsely reported as successful.

Migration `infrastructure\postgres\002_ingestion_metadata.sql` extends the Phase 2 metadata schema without replacing it. The CLI applies both idempotent SQL migration files through `scripts.init_database`.

### PowerShell commands

Run from the project root after PostgreSQL is available and `.env` has been configured:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
python -m scripts.init_database

# Full CSV or JSON load
python -m ingestion.run --source csv --dataset customers --mode full --path storage\sample_data\customers.csv
python -m ingestion.run --source json --dataset products --mode full --path storage\sample_data\products.json --json-format array

# PostgreSQL source. Set INGEST_SOURCE_DATABASE_URL in .env to use a separate source database.
python -m ingestion.run --source postgres --dataset orders --mode incremental --lookback-seconds 300

# REST API. Configure INGEST_API_URL, INGEST_API_TOKEN and optional record/next paths in .env.
python -m ingestion.run --source api --dataset products --mode full

pytest ingestion\tests backend\tests
```

CSV/JSON source paths, delimiters, encoding, API paging, batch size, source schema/table, and lookback can be set through CLI options; secrets and database URLs are environment-driven. For example, `--delimiter ";"`, `--batch-size 500`, and `--lookback-seconds 600`.
Use an existing input file in place of the sample CSV/JSON paths above. For PostgreSQL-to-PostgreSQL tests, first generate the Phase 2 sample rows with `python -m scripts.generate_data --mode initial`, then run the PostgreSQL connector against the configured source schema/table.

Inspect ingestion execution metadata and watermarks in PostgreSQL:

```sql
SELECT b.id, p.name AS pipeline, d.name AS dataset, b.status, b.ingestion_mode,
       b.records_received, b.records_loaded, b.records_updated, b.records_rejected,
       b.records_skipped, b.watermark_before, b.watermark_after, b.error_detail,
       b.started_at, b.finished_at
FROM dataops.ingestion_batches b
LEFT JOIN dataops.pipeline_runs r ON r.id = b.pipeline_run_id
LEFT JOIN dataops.pipelines p ON p.id = r.pipeline_id
LEFT JOIN dataops.datasets d ON d.id = b.dataset_id
ORDER BY b.started_at DESC LIMIT 20;

SELECT d.name, w.watermark_key, w.watermark_value, w.updated_at
FROM dataops.ingestion_watermarks w
JOIN dataops.datasets d ON d.id = w.dataset_id;

SELECT ingestion_batch_id, dataset_id, record_key, source_locator, rejection_reason, payload
FROM dataops.rejected_records ORDER BY rejected_at DESC LIMIT 20;
```

---

## Phase 4 — Medallion Architecture

Phase 3 ingestion now writes each extracted record (including connector parse rejections) to immutable Bronze Parquet before target validation. Bronze files are partitioned by dataset, ingestion date, and ingestion batch; the original decoded payload and source locator are retained.

The Python Silver transformations normalize columns and types, validate required fields and foreign keys, deduplicate primary keys, and write invalid/duplicate records with explicit reasons to `silver/rejected_<dataset>`. Gold builds dimensional facts and aggregates, stores Parquet snapshots, and publishes atomically to the PostgreSQL `warehouse` schema. Sales revenue is aggregated from one row per order; payments and order items are not joined into revenue calculations, preventing fanout.

`MEDALLION_STORAGE_BACKEND=local` stores files beneath `storage`. Set it to `minio` to use the configured MinIO endpoint/bucket/credentials. Start MinIO through the optional Compose profile. Transformation metadata uses `dataops.transformation_runs` and `dataops.transformation_batch_lineage`; SQL schema additions are in `infrastructure\postgres\003_medallion_warehouse.sql`.

See [docs/pipeline_documentation.md](docs/pipeline_documentation.md) for workflow, retry and incremental behavior; [docs/database_design.md](docs/database_design.md) for Gold table grains; [docs/data_dictionary.md](docs/data_dictionary.md) for source and layer fields; and [docs/architecture.md](docs/architecture.md) for the architecture overview.

### Windows PowerShell execution

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
python -m scripts.init_database

# Optional MinIO. For local Parquet storage, keep MEDALLION_STORAGE_BACKEND=local.
# Set MEDALLION_STORAGE_BACKEND=minio in .env to enable the MinIO client.
docker compose --profile storage up -d postgres minio

# Ingestion to PostgreSQL and immutable Bronze
python -m ingestion.run --source postgres --dataset customers --mode full

# Process new Bronze batches to Silver, then build Gold warehouse and Parquet snapshots
python -m processing.python.run_transformation --layer all

# Reprocess Silver batches or rebuild the Gold full snapshot independently
python -m processing.python.run_transformation --layer silver --full
python -m processing.python.run_transformation --layer gold

pytest ingestion\tests processing\tests backend\tests
```

Inspect Bronze/Silver/Gold Parquet locally with:

```powershell
python -c "from storage.object_store import ParquetObjectStore; s=ParquetObjectStore(); p=s.list_parquet('bronze','customers'); print(p); print(s.read_records(p[0])[:2] if p else [])"
```

Gold verification SQL:

```sql
SELECT count(*) AS non_cancelled_orders, sum(total_amount) AS gross_revenue
FROM warehouse.fact_orders
WHERE status <> 'cancelled';

SELECT sum(gross_revenue) AS daily_mart_revenue
FROM warehouse.mart_daily_sales;

SELECT status, payment_count, amount
FROM warehouse.mart_payment_status
ORDER BY status;

SELECT target_layer, status, count(*) AS runs, sum(records_written) AS records_written
FROM dataops.transformation_runs
GROUP BY target_layer, status
ORDER BY target_layer, status;
```

---

## Phase 5 — Apache Airflow Orchestration

Airflow 2.10.5 with `LocalExecutor` is available through the optional `airflow` Compose profile. Its PostgreSQL metadata database is separate from the application's `dataops` database. Six DAGs orchestrate source ingestion, Bronze verification, Bronze-to-Silver, Silver-to-Gold, the end-to-end pipeline, and periodic execution-health checks. The adapters reuse the existing ingestion and transformation classes; they do not carry records through XCom.

The ingestion engine already writes each committed batch to Bronze. Airflow validates that exact batch's stored Parquet output, preserving the existing immutable path. Retries reuse a DAG-run-scoped batch ID and identical Bronze writes are idempotent.

After copying `.env.example` to `.env` and changing the local development passwords, start Airflow from the repository root:

```powershell
docker compose up -d postgres
python -m pip install -r backend\requirements.txt
python -m scripts.init_database
docker compose --profile airflow up -d --build
docker compose exec airflow-webserver airflow dags list
docker compose exec airflow-webserver airflow dags list-import-errors
```

Open `http://localhost:8080` and use `AIRFLOW_ADMIN_USERNAME` and `AIRFLOW_ADMIN_PASSWORD` from `.env`. For MinIO-backed object storage, set `MEDALLION_STORAGE_BACKEND=minio` and start both profiles:

```powershell
docker compose --profile airflow --profile storage up -d --build
```

Trigger and inspect an end-to-end run:

```powershell
docker compose exec airflow-webserver airflow dags trigger full_data_pipeline `
  --conf '{"source":"postgres","dataset":"orders","mode":"incremental"}'
docker compose logs -f airflow-scheduler airflow-webserver
```

The full pipeline is scheduled daily at 02:00 by default; `AIRFLOW_FULL_PIPELINE_SCHEDULE` changes it. The standalone ingestion DAG is manual by default to avoid duplicate schedules; `AIRFLOW_SOURCE_INGESTION_SCHEDULE` can enable a separate schedule. The health monitor runs every 15 minutes by default. See [docs/orchestration.md](docs/orchestration.md) for file-source/API run examples, metadata SQL, retry behavior, resource limits and ARM64 verification commands.

Airflow-attempt and health-event metadata are added by [004_airflow_orchestration.sql](infrastructure/postgres/004_airflow_orchestration.sql). Apply migrations with `python -m scripts.init_database` before triggering DAGs.

---

## Phase 6 — PySpark and dbt

The optional Spark path reads immutable Bronze Parquet, validates and standardizes batches, writes historical Silver/rejected Parquet, and publishes the latest record per primary key to the dedicated PostgreSQL `spark_silver` schema. dbt reads that typed snapshot and builds its own staging, intermediate, and mart schemas (`dbt_staging`, `dbt_intermediate`, `dbt_marts`). Existing Python transformations and `warehouse` outputs remain available. See [docs/spark_dbt_architecture.md](docs/spark_dbt_architecture.md) for the flow and lineage details.

Install the optional tools and prepare PostgreSQL:

```powershell
python -m pip install -r requirements-spark.txt -r requirements-dbt.txt
python -m scripts.init_database
```

With source data available in Bronze and `.env` configured, run Spark and dbt independently:

```powershell
python -m processing.spark.jobs.bronze_to_silver
python -m processing.dbt.run_dbt parse
python -m processing.dbt.run_dbt debug
python -m processing.dbt.run_dbt run
python -m processing.dbt.run_dbt test
```

Run focused/regression tests:

```powershell
python -m pytest processing\tests orchestration\tests ingestion\tests -q
```

The Spark session defaults to `local[2]` with bounded memory. Native Windows Spark may need a compatible Hadoop `winutils.exe`; if Spark cannot initialize Hadoop, use WSL2/Linux or the optional Linux Airflow container. Airflow runs the order Spark Silver -> Silver validation -> dbt models -> dbt tests -> mart validation. Enable and inspect the container profile with:

```powershell
docker compose up -d postgres
python -m scripts.init_database
docker compose --profile airflow up -d --build
docker compose exec airflow-webserver airflow dags list-import-errors
```

For exact setup, limitations, and verification guidance, see [docs/spark.md](docs/spark.md) and [docs/dbt.md](docs/dbt.md). Live dbt model execution requires the PostgreSQL credentials and Spark-published source tables; successful dbt parsing alone does not confirm connectivity.

---

## Phase 7 — Data Quality and Observability

The configurable custom engine evaluates source/Bronze/Silver and supported dbt Gold datasets. It complements ingestion validation, Spark quarantine, and dbt tests; those existing checks are collected rather than redundantly executed. Quality runs/results, schema snapshots, freshness/volume observations, and deduplicated actionable issues are stored in the `dataops` schema by migration `006_data_quality_observability.sql`. Airflow runs gates after Bronze, Silver, and dbt stages, with configurable blocking severities. The periodic health DAG also summarizes real Airflow task-attempt telemetry.

Apply migrations and run a quality check:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
docker compose up -d postgres
python -m scripts.init_database
python -m data_quality.run --dataset orders --layer source
python -m pytest data_quality\tests orchestration\tests -q
```

Quality checks can use a batch-scoped Bronze or Silver input, or implemented dbt Gold marts:

```powershell
python -m data_quality.run --dataset orders --layer bronze --batch-id <INGESTION_BATCH_UUID>
python -m data_quality.run --dataset orders --layer silver --batch-id <INGESTION_BATCH_UUID>
python -m data_quality.run --dataset orders --layer gold
```

The PostgreSQL issue deduplication/resolution integration test is opt-in and requires the configured application database:

```powershell
$env:QUALITY_INTEGRATION_TESTS = "1"
python -m pytest data_quality\tests\test_quality_postgres.py -q
Remove-Item Env:QUALITY_INTEGRATION_TESTS
```

Thresholds, alert channels, and Airflow gating are configured in `.env.example`; webhook/email are optional. See the Phase 7 docs linked above for the complete configuration and verification details.

---

## Phase 8 — Kafka and Debezium CDC

The optional `cdc` Docker Compose profile runs a single-node Kafka KRaft broker, Debezium PostgreSQL connector, topic bootstrap, and standalone Python consumer. PostgreSQL logical replication publishes changes from the existing eight `source` tables. The consumer writes immutable raw envelopes to Bronze, records durable event receipts and offsets in `dataops`, and maintains a current-state CDC overlay for dbt staging. Batch ingestion remains unchanged; CDC does not automatically run Spark or dbt.

This implementation provides **at-least-once** delivery with idempotent event receipts/current-state updates; it does not claim exactly-once processing. Kafka offsets are committed only after event storage and metadata persistence succeed. Malformed events are preserved in Bronze and routed to `cdc.dlq`. The optional Airflow `cdc_health_monitoring` DAG checks connector, topic, consumer-heartbeat, and lag health and is manual by default.

Apply the current schema migrations, then start the CDC profile:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-streaming.txt
docker compose up -d postgres
python -m scripts.init_database
docker compose --profile cdc up -d --build
docker compose --profile cdc ps
Invoke-RestMethod -Uri http://localhost:8083/connectors/dataops-postgres-source/status
python -m pytest streaming\tests orchestration\tests -q
```

Set `POSTGRES_PASSWORD` and `CDC_DB_PASSWORD` in local `.env` before startup. The Kafka and Debezium images have Linux ARM64 manifests, but their actual pull/start behavior depends on Docker Desktop's Linux/ARM64 configuration and available memory. Live connector, Kafka, PostgreSQL, Airflow, and end-to-end CDC behavior must be verified on a machine with Docker Desktop and working database credentials; unit tests do not establish that runtime integration works. Refer to the four Phase 8 docs linked above for exact insert/update/delete, restart, and offset checks.

---

## Phase 9 — FastAPI Backend

The FastAPI application exposes the existing DataOps records and integrations under `/api/v1`. It includes dashboard aggregates, pipelines, ingestion, datasets, quality, observability, issue lifecycle, Airflow, CDC, and lineage endpoints. The API reads the existing PostgreSQL schemas and reuses the quality and orchestration services; it does not create hardcoded dashboard data or a second workflow engine.

Configure `API_SECRET_KEY` and hashed users in `API_USERS_JSON` in `.env`, then run:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
docker compose up -d postgres
python -m scripts.init_database
python -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000 --reload
```

In another PowerShell window:

```powershell
Invoke-RestMethod -Uri http://127.0.0.1:8000/health
Invoke-WebRequest -Uri http://127.0.0.1:8000/docs | Select-Object StatusCode
python -m pytest backend\tests -q
```

Login uses PBKDF2-hashed passwords and HS256 bearer tokens; viewers can read and admins can trigger allowlisted Airflow jobs or update issue state. Airflow and CDC endpoints report external-service unavailability rather than substituting fake data. See the Phase 9 docs for account setup, API examples, role requirements, and test coverage. Database-dependent endpoints require reachable PostgreSQL; Airflow, Kafka, and Debezium endpoints additionally require their optional services.

---

## Phase 10 — React Monitoring Dashboard

The React frontend provides JWT login, protected routes, a reusable dark/light application layout, and integrated pages for overview, pipelines, ingestion, datasets, quality, observability, issues, CDC, lineage, and settings.

Start the frontend:

```powershell
cd frontend
npm ci
npm run dev
```

Open `http://127.0.0.1:5173`. The backend must be available at `http://127.0.0.1:8000`. Build with `npm run build`.

See [docs/frontend_architecture.md](docs/frontend_architecture.md), [docs/dashboard_pages.md](docs/dashboard_pages.md), and [docs/frontend_setup.md](docs/frontend_setup.md).

---

## Phase 11 — Testing, CI, Docker, and final verification

The default Compose stack now starts PostgreSQL, FastAPI, and the React
dashboard. The frontend is served by Nginx and proxies `/api/` requests to the
backend on the internal Compose network. MinIO (`storage`), Airflow (`airflow`),
and Kafka/Debezium (`cdc`) remain optional profiles.

Prepare `.env` and configure non-default local database credentials, a signing
key, and a PBKDF2-backed user as described in
[docs/deployment.md](docs/deployment.md). Then start and verify the core app:

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
Invoke-RestMethod -Uri http://127.0.0.1:8000/health
Invoke-WebRequest -Uri http://127.0.0.1:5173/health | Select-Object StatusCode
```

Open `http://127.0.0.1:5173` to sign in. The API health response must report
`database.status` as `connected` before claiming the database-backed dashboard
is working. Start optional profiles with, for example,
`docker compose --profile airflow up --build -d` or
`docker compose --profile cdc up --build -d`.

Run the complete local Python suite and Ruff checks from the repository root:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt -r requirements-streaming.txt
python -m pytest -q
python -m ruff check backend\app backend\tests data_quality ingestion orchestration processing scripts storage streaming
```

Build the frontend from `frontend` with `npm ci` followed by `npm run build`.
GitHub Actions runs backend tests/lint and the frontend production build. The
frontend currently has no automated test runner. See
[Deployment, testing, and troubleshooting](docs/deployment.md) for environment
variables, optional integration-test commands, profile startup, and
verification boundaries. Live database, full pipeline, Airflow, Spark/dbt,
MinIO, and CDC behavior must be reported only after those services have actually
been exercised.
