# DataOps AI: Master Project Guide

This guide describes the repository as it is implemented, not an aspirational
architecture. The detailed guides linked below contain more examples and
subsystem-specific walkthroughs. Optional services and paths that have not been
verified against live infrastructure are identified as such.

## 1. Project overview

### In plain language

DataOps AI is a local e-commerce data platform. It takes business records from
sources such as PostgreSQL, files, and REST endpoints; keeps a raw copy; builds
cleaner analytical data; and records whether the pipelines and data checks
succeeded. Engineers can inspect those records through an API and a browser
dashboard.

The business example is an online store. Customers, orders, order items,
payments, products, inventory, shipments, and returns are represented in the
source schema. A data engineer or analyst can follow their movement from source
tables into raw storage and analytical models, then investigate failed batches,
quality issues, or pipeline execution history.

### In technical terms

The repository combines batch ingestion, a Bronze/Silver/Gold-style storage
flow, PostgreSQL metadata and warehouse schemas, optional Spark/dbt processing,
Airflow DAGs, a configurable quality/observability engine, an optional
Kafka/Debezium change-data-capture path, FastAPI endpoints, and a React
monitoring UI. It is more than a single ETL script because it also records
execution metadata, watermarks, rejected records, quality history, lineage, and
operational status.

It is a development/demo project, not a claim of production deployment. Several
integrations require optional services and live verification.

## 2. Current implementation and confidence

| Area | Repository evidence | Status |
|---|---|---|
| PostgreSQL source schema and generator | `infrastructure/postgres/001_initial_schema.sql`, `ingestion/generators/`, `scripts/generate_data.py` | Implemented; live DB contents depend on local setup |
| Batch ingestion | `ingestion/` and `dataops` metadata migrations | Implemented with source-specific behavior, validation, rejection records, watermarks, and upserts |
| Local/MinIO Parquet storage | `storage/object_store.py` | Implemented; MinIO operation is optional and environment-dependent |
| Python Bronze/Silver/Gold path | `processing/python/` | Implemented as a reusable path |
| Airflow orchestration | `orchestration/dags/`, `orchestration/tasks/` | DAGs and task adapters exist; live scheduler execution is environment-dependent |
| Spark and dbt path | `processing/spark/`, `processing/dbt/` | Implemented; integration requires the relevant runtime/database |
| Quality and observability | `data_quality/` | Implemented; pipeline health persistence excludes schema snapshots, which are not applicable to the pipeline layer |
| Kafka/Debezium CDC | `streaming/`, `infrastructure/kafka/` | Implemented as an optional path; live broker/connect delivery was not verified in this documentation task |
| FastAPI | `backend/app/` | Routes and tests exist; database-backed runtime requires PostgreSQL |
| React UI | `frontend/src/` | Dashboard pages are implemented in a compact app; no frontend test runner/tests are present |
| Docker Compose | `docker-compose.yml` | Default stack includes PostgreSQL, FastAPI, and a React/Nginx frontend; MinIO, Airflow, and CDC remain optional profiles |
| CI workflows | `.github/workflows/backend.yml`, `.github/workflows/frontend.yml` | Backend tests/Ruff and frontend build on pushes, pull requests, and manual dispatch |

During the prior local run, JWT login and `/api/v1/auth/me` were verified, but
the API health endpoint reported PostgreSQL disconnected. Therefore live
dashboard statistics and database-backed page flows are not claimed as
verified.

## 3. Technology stack

The table lists technologies that have implementation evidence in source or
configuration. Docker/MinIO/Airflow/Kafka/Spark are optional at runtime; their
presence in the repository does not mean they are running.

| Technology | What it does here | Where to inspect |
|---|---|---|
| Python | Implements ingestion, transforms, quality, CDC worker, API, and scripts | `ingestion/`, `processing/`, `data_quality/`, `streaming/`, `backend/`, `scripts/` |
| SQL | Defines schemas, migrations, data queries, dbt models, and macros | `infrastructure/postgres/`, `processing/dbt/` |
| PostgreSQL | Source records, operational metadata, snapshots, quality history, and warehouse tables | `infrastructure/postgres/`, `backend/app/database.py` |
| SQLAlchemy / psycopg | Python database engine and SQL access | `backend/app/database.py`, service/repository code, requirements files |
| Pandas | Python transformation and tabular workflows where used | `processing/python/` |
| PyArrow / Parquet | Reads/writes Parquet objects in local or MinIO storage | `storage/object_store.py`, Spark jobs |
| MinIO | Optional S3-compatible object store backend | `storage/object_store.py`, Compose `storage` profile |
| Apache Airflow | Schedules and sequences batch, transform, quality, and monitoring tasks | `orchestration/dags/`, `orchestration/tasks/` |
| PySpark | Bronze-to-Silver distributed processing and a typed PostgreSQL snapshot | `processing/spark/` |
| dbt Core | SQL-based staging, intermediate, and mart transformations/tests | `processing/dbt/` |
| Apache Kafka | Optional broker for change events | `streaming/kafka/`, Compose `cdc` profile |
| Debezium / Kafka Connect | Captures PostgreSQL logical changes and publishes them to Kafka | `infrastructure/kafka/postgres-connector.json`, Compose `cdc` profile |
| FastAPI / Pydantic | Authenticated REST API, validation, OpenAPI docs | `backend/app/` |
| JWT (HS256) and PBKDF2 | Bearer authentication and password verification | `backend/app/security.py` |
| React / TypeScript | Browser monitoring application | `frontend/src/`, `frontend/tsconfig.json` |
| Vite | Frontend development server and production bundler | `frontend/vite.config.ts`, `frontend/package.json` |
| Tailwind CSS | Utility CSS framework configuration and directives | `frontend/tailwind.config.js`, `frontend/src/index.css` |
| Recharts | Dashboard charts | `frontend/src/App.tsx` |
| Lucide React | UI icons | `frontend/src/App.tsx` |
| Docker Compose | Local infrastructure profiles and service wiring | `docker-compose.yml` |
| Pytest | Python test suites | `backend/tests/`, `ingestion/tests/`, `data_quality/tests/`, `orchestration/tests/`, `processing/tests/`, `streaming/tests/` |

No ML, LLM, RAG, chatbot, or generative AI feature is part of the application
scope.

## 4. Repository map

The following is a project-oriented tree, omitting caches, generated build
outputs, installed dependencies, and placeholder-only files. See
[source_file_inventory.md](./source_file_inventory.md) for the application-file
inventory and
[PROJECT_LEARNING_ROADMAP.md](./PROJECT_LEARNING_ROADMAP.md) for a reading
sequence.

```text
DataOps-AI/
|-- backend/
|   |-- app/
|   |   |-- api/v1/endpoints/
|   |   |-- middleware/
|   |   |-- schemas/
|   |   |-- services/
|   |   |-- config.py, database.py, dependencies.py, security.py, main.py
|   |-- tests/
|-- data_quality/
|   |-- configurations/
|   |-- engine/
|   |-- integrations/
|   |-- tests/
|-- docs/
|-- frontend/
|   |-- src/App.tsx, main.tsx, index.css, services/api.ts
|-- infrastructure/
|   |-- postgres/001_initial_schema.sql ... 007_kafka_cdc.sql
|   |-- kafka/
|-- ingestion/
|   |-- config/, generators/, loaders/, metadata/, sources/, validation/, watermark/
|   |-- tests/
|-- orchestration/
|   |-- config/, dags/, plugins/, tasks/
|   |-- tests/
|-- processing/
|   |-- dbt/
|   |-- python/{bronze,silver,gold}/
|   |-- spark/
|   |-- tests/
|-- scripts/
|-- storage/
|-- streaming/
|   |-- debezium/, kafka/, processors/, tests/
|-- tests/
|-- docker-compose.yml
|-- .env.example
|-- requirements*.txt
|-- README.md
```

The root `tests/unit`, `tests/integration`, and `tests/end_to_end` directories
contain package placeholders; the substantive test modules live with the
subsystems shown above and under `backend/tests`.

## 5. Architecture

```mermaid
flowchart LR
  SRC[(PostgreSQL source)]
  FILES[CSV and JSON files]
  API_SRC[External REST source]
  DEB[Debezium / Kafka Connect]
  KAFKA[(Kafka topics)]
  CONSUMER[CDC consumer]
  INGEST[Python batch ingestion]
  BRONZE[(Bronze Parquet<br/>local or MinIO)]
  SPARK[PySpark Bronze to Silver]
  SILVER[(Silver Parquet)]
  SNAP[(spark_silver PostgreSQL snapshot)]
  DBT[dbt SQL models and tests]
  GOLD[(dbt_marts and warehouse schemas)]
  AIRFLOW[Airflow DAGs]
  META[(PostgreSQL dataops metadata)]
  QUALITY[Quality and observability]
  API[FastAPI]
  UI[React monitoring dashboard]

  SRC --> INGEST
  FILES --> INGEST
  API_SRC --> INGEST
  INGEST --> BRONZE
  INGEST --> SRC
  SRC --> DEB --> KAFKA --> CONSUMER --> BRONZE
  CONSUMER --> META
  BRONZE --> SPARK --> SILVER
  SPARK --> SNAP --> DBT --> GOLD
  AIRFLOW -. coordinates .-> INGEST
  AIRFLOW -. coordinates .-> SPARK
  AIRFLOW -. coordinates .-> DBT
  AIRFLOW -. invokes checks .-> QUALITY
  INGEST --> META
  SPARK --> META
  DBT --> META
  QUALITY --> META
  META --> API --> UI
```

The direct Python Silver/Gold path also exists under `processing/python/`.
The end-to-end Airflow pipeline is the Spark/dbt path; do not describe the
legacy Python Gold publisher as the output of that particular DAG.

### Architecture walk-through

1. A source may be a PostgreSQL table, configured CSV/JSON input, or REST
   endpoint. The source definitions and entity field/key metadata are configured
   in `ingestion/config/source_config.py`.
2. The ingestion runner extracts records, optionally persists a raw Bronze
   representation, validates/coerces each row, and writes accepted records to
   `source.<dataset>`. Rejected records and run counts are stored separately.
3. Each ingestion run has a batch/run identity. A successful complete run may
   advance its watermark. The SQL metadata records source, dataset, batch, run,
   rejection, and watermark information.
4. PySpark reads stored Bronze Parquet batch objects, transforms accepted rows
   to Silver, and records rejects and transformation lineage. It also writes a
   latest typed dataset snapshot under `spark_silver` for dbt SQL sources.
5. dbt reads the Spark snapshot, builds staging/intermediate models and marts,
   and executes configured tests. CDC current-state rows can overlay the
   baseline through a dbt macro.
6. Airflow coordinates ordered tasks and stores task-attempt telemetry. Python
   runners and integrations do the actual work; Airflow does not replace them.
7. The custom quality/observability code persists check results, issue records,
   observations, and schema snapshots to `dataops`.
8. FastAPI reads persisted records, applies authentication/authorization, and
   exposes JSON responses. React calls these endpoints and renders status,
   tables, KPIs, and charts.

## 6. End-to-end e-commerce example

Suppose a customer places an order and pays for it.

1. The source system inserts customer/order/order-item/payment rows into
   `source.*`.
2. A batch source adapter retrieves rows. An incremental run starts from its
   saved composite watermark (configured timestamp plus tie-breaker); a full
   run does not use a previous cursor as its lower bound.
3. Each record is validated and normalized. Accepted rows are upserted into
   their source-schema table; row-level failures are retained as rejected
   records. If the runner has a Bronze writer, raw rows/rejections are written
   to batch-scoped Parquet objects.
4. Ingestion metadata records the batch's status, counters, source/dataset,
   cursor-before/after, errors, and timing. A failed or partial batch does not
   advance its cursor.
5. Airflow can run the full DAG: source check, ingestion, ingestion
   validation, Bronze checks/quality, Spark Silver processing, Silver checks,
   dbt run/tests, Gold checks/quality, and completion.
6. Spark groups Bronze objects by batch, processes unseen batches unless a full
   rebuild was requested, writes Silver and rejected-record Parquet, and
   updates its current-state PostgreSQL snapshot.
7. dbt builds models. For example, an order fact model is built from staging
   order/item relationships; it should be interpreted at its declared grain.
   Joining facts of different grain without pre-aggregation can multiply rows
   and double-count measures.
8. Quality results and observability metrics are persisted and may create or
   update an issue. The issue status is managed through the quality repository
   and API.
9. The API returns persisted real records. The dashboard renders them; if the
   API or database is unavailable, the UI should show an error state rather
   than substitute a synthetic count.

## 7. Batch ingestion, watermarks, and recovery

`IngestionRunner.run` is the central coordinator. It uses configured sources,
the data-source adapter, a validator, an upsert writer, an optional Bronze
writer, and metadata tracking. Source implementations include PostgreSQL,
CSV, JSON, and REST/API.

### Full and incremental execution

- **Full:** extracts the configured source without using the prior cursor as an
  incremental lower bound. It still uses configured keys and validations.
- **Incremental:** loads the saved per-dataset watermark and extracts records
  newer than the cursor. Timestamps can tie, so the implementation maintains a
  compound `(watermark value, tie-breaker)` cursor; PostgreSQL extraction orders
  by watermark and configured key.
- **API retry:** the REST adapter uses bounded retries and backoff for selected
  transient responses (including throttling and server errors).
- **Row failures:** malformed/invalid rows are rejected and counted; a run with
  row rejects becomes `partial`. An extraction-level failure becomes `failed`.
- **Cursor safety:** the cursor advances only when extraction succeeds and no
  row rejections remain. Failed/partial runs keep the old cursor so a later
  run can revisit the affected range.

The target upsert avoids changing rows whose values are unchanged. Identical
duplicate keys in a batch are skipped; conflicting duplicate key payloads are
rejected. Stable Airflow run/batch IDs support safe retries, with an important
limitation: the Airflow adapter can return the prior `partial` result rather
than retrying only its rejected rows. A 100-new/10-updated example therefore
means 100 accepted unseen keys are inserted, 10 existing keys are updated only
if their values differ, and records rejected by validation are not counted as
successful writes. Exact counter names are adapter/run dependent; never infer
source read count from database rows affected.

See [pipeline_documentation.md](./pipeline_documentation.md) and
[data_dictionary.md](./data_dictionary.md) for detailed field and status
definitions.

## 8. Medallion layers and analytical models

| Layer | Purpose and implementation |
|---|---|
| Bronze | Immutable raw, batch-partitioned Parquet. Path layout includes layer, dataset, `ingestion_date`, `batch_id`, and part. It can use local filesystem storage or MinIO. |
| Silver | PySpark cleans/types/deduplicates/validates Bronze data into batch-specific Parquet and explicit rejected records; transformation runs and batch lineage are recorded. |
| Gold / marts | dbt builds staging, intermediate, and marts schemas from `spark_silver` snapshots. A separate Python Gold pipeline publishes legacy `warehouse.*` structures. |

`storage/object_store.py` implements the Parquet storage abstraction. Bronze
writes are protected from overwrite when marked immutable; derived Silver/Gold
batches can be deleted and recomputed for retry. `processing/spark/jobs/` holds
Spark jobs, while `processing/dbt/models/` and `processing/dbt/macros/` hold SQL
models and reusable SQL logic.

The dbt project has 5 staging models, 3 intermediate models, and 7 marts. Its
sources are the Spark current-state tables for customers, products, orders,
order items, and payments. Marts include customer/product dimensions, order and
payment facts, and summary models. Warehouse tables are not the same thing as
the dbt marts schema.

Fact tables have a declared grain such as one row per order or one row per
payment attempt; dimensions describe entities such as a customer or product.
Joining a one-row-per-order fact to many order items changes the result grain.
Summing order-level amounts after that join can count the same order more than
once unless the data is aggregated to a consistent grain first.

## 9. Airflow orchestration

A DAG is a directed acyclic graph of tasks. A task is one operation, and
dependencies specify which operation must finish before another starts.
Airflow invokes the existing ingestion, Spark, dbt, validation, and monitoring
adapters rather than reimplementing their data logic.

The repository defines seven DAGs:

| DAG | Schedule/default behavior | Main sequence |
|---|---|---|
| `full_data_pipeline` | Daily at `0 2 * * *` by default | source check -> ingestion -> ingestion validation -> Bronze checks/quality -> Spark Silver -> Silver checks/quality -> dbt run/tests -> Gold checks/quality -> completion |
| `source_ingestion` | Environment-configurable; may be disabled | source check -> ingestion -> ingestion validation -> Bronze validation/quality |
| `bronze_ingestion` | Manual | discover latest successful/partial batch -> Bronze storage/count/quality checks |
| `bronze_to_silver` | Manual | Bronze check -> Spark transform -> Silver validation/quality |
| `silver_to_gold` | Manual | refresh Spark current-state snapshot -> dbt run/tests -> Gold validation/quality |
| `pipeline_health_monitoring` | Every 15 minutes by default | scan Airflow task health -> calculate/persist observability |
| `cdc_health_monitoring` | Manual by default | one CDC health check |

Task retry count/delay are environment-configurable, but some validation and
transformation tasks explicitly opt out of retries. Task execution details are
stored in `dataops.airflow_task_executions`.

## 10. PySpark and dbt

### PySpark

The Bronze-to-Silver job groups Parquet objects by batch. Spark reads them as
DataFrames; transformations are lazy until an action (for example writing
output) executes. Batch-level processing supports skipping already recorded
batches, and full mode permits rebuilding derived output. The job writes
Silver/rejection Parquet and a typed latest-row snapshot to `spark_silver`
through JDBC. Spark driver/executor memory and parallelism are configured by
environment values in the Spark configuration.

### dbt

dbt uses declared sources, SQL models, model dependencies (`ref`), schema
configuration, and tests. The project creates staging/intermediate/mart
schemas. Airflow invokes dbt run/test commands; the quality integration reads
existing dbt test results and records them rather than running dbt tests a
second time.

CDC overlay macros make dbt choose current CDC rows over baseline Spark rows
and apply deletes for supported models. This is a downstream overlay, not a
claim that the CDC consumer runs the general quality rules.

## 11. Data quality and observability

**Data quality** asks whether records satisfy explicit rules (for example
completeness, uniqueness, validity, relationships, and domain constraints).
**Observability** stores signals over time to show freshness, volume, schema
changes, pipeline errors, duration, and retries. **Validation** is one check at
a point in a workflow; **monitoring** repeatedly measures system or dataset
health.

`data_quality/configurations/rules.yml` holds rule configuration.
`QualityEngine.run` selects enabled rules for dataset/layer, executes them,
adds rejection-aware checks where applicable, invokes observations, then
persists the results. `QualityRepository.persist_run` stores dataset run/results,
observations, schema snapshots, and issue updates transactionally. Pipeline
health runs persist their run and observations without a dataset schema
snapshot. Issues use a stable fingerprint and occurrence counts; lifecycle
updates are validated.
Airflow can apply configured blocking severity after persistence, so a failed
gate does not erase the result that caused it.

Observability records freshness age, volume and percentage changes, schema
snapshots, and pipeline task statistics. Pipeline health records use the
`pipeline` layer, which is intentionally excluded from schema snapshot inserts
because migration 006 restricts snapshots to source/medallion data layers. A
regression test covers pipeline-run and observation persistence without an
inapplicable schema snapshot.

See [data_quality.md](./data_quality.md), [quality_rules.md](./quality_rules.md),
and [data_observability.md](./data_observability.md).

## 12. Kafka and Debezium CDC

Batch ingestion reads source data on demand or schedule. CDC captures committed
row changes from PostgreSQL logical replication via Debezium/Kafka Connect and
delivers them through Kafka topics to a separate consumer.

The connector uses PostgreSQL `pgoutput`, an initial snapshot, a persistent
replication slot, and delete tombstones. The parser maps Debezium operations:
`c` create, `u` update, `d` delete, and `r` snapshot. The consumer validates
messages, writes immutable CDC Bronze records, and persists the event receipt,
current-state overlay, offsets, counters, and event observations in
PostgreSQL. It commits Kafka offset `message.offset + 1` only after event
processing succeeds. The database and Kafka are not one distributed
transaction, so the design is at-least-once, not exactly-once.

Malformed events are written to the configured dead-letter topic before their
rejection is recorded. A transient processing exception seeks to the failing
offset and retries without progressing later records in that partition; there
is no configured maximum retry count for this path, so a poison record can
block that partition. A later null Kafka tombstone does not itself mutate
current state; the parsed delete event already represented the deletion.

The CDC quality caveat is important: the consumer does not call
`QualityEngine`. The quality source reader reads ordinary dataset Bronze paths,
whereas CDC objects are written under `cdc_<dataset>`. General configured
quality rules do not automatically validate CDC messages or the overlay.

Details and operations are in [cdc_architecture.md](./cdc_architecture.md),
[debezium_cdc.md](./debezium_cdc.md), and [cdc_operations.md](./cdc_operations.md).

## 13. Database and metadata

The versioned SQL migrations are `infrastructure/postgres/001_initial_schema.sql`
through `007_kafka_cdc.sql`. `scripts/init_database.py` reads them in
lexicographic order and executes semicolon-delimited statements inside a
transaction.

The database has three broad classes of data:

1. **Business/source data:** `source.customers`, `products`, `orders`,
   `order_items`, `payments`, `inventory`, `shipments`, and `returns`.
2. **Operational metadata:** `dataops` source/dataset/pipeline/run/batch/watermark
   and rejection records; transformation lineage; Airflow task/health records;
   quality check results/issues; observability observations/schema snapshots;
   and CDC connector/consumer/event/offset/current-state records.
3. **Analytics:** Spark current-state tables in `spark_silver`, dbt schemas
   (`dbt_staging`, `dbt_intermediate`, `dbt_marts`), and the legacy Python
   publisher's `warehouse` tables.

Key relationships are source orders -> customers; order items -> orders and
products; payments/shipments -> orders; returns -> order items. Ingestion
batches reference datasets and sources; transformation lineage connects source
batches to target layers; quality results belong to a check run and can create
issues.

```mermaid
erDiagram
  CUSTOMERS ||--o{ ORDERS : places
  ORDERS ||--|{ ORDER_ITEMS : contains
  PRODUCTS ||--o{ ORDER_ITEMS : sold_as
  ORDERS ||--o{ PAYMENTS : paid_by
  ORDERS ||--o{ SHIPMENTS : fulfilled_by
  ORDER_ITEMS ||--o{ RETURNS : returned_as
  DATA_SOURCES ||--o{ DATASETS : supplies
  DATASETS ||--o{ INGESTION_BATCHES : loaded_as
  PIPELINES ||--o{ PIPELINE_RUNS : executes
  PIPELINE_RUNS ||--o{ INGESTION_BATCHES : contains
  QUALITY_CHECK_RUNS ||--o{ QUALITY_CHECK_RESULTS : evaluates
  DATASETS ||--o{ QUALITY_ISSUES : has
```

The ER diagram summarizes relationships; consult migrations for actual key
columns, nullability, constraints, and additional tables. See
[database_guide.md](./database_guide.md), [database_design.md](./database_design.md),
and [data_dictionary.md](./data_dictionary.md).

## 14. FastAPI backend and API contracts

`backend/app/main.py` creates the FastAPI app, installs CORS and request context
middleware, includes the v1 router, and defines consistent HTTP, validation,
SQLAlchemy, and unexpected-error handlers. `backend/app/database.py` provides
the SQLAlchemy engine and request connection dependency. `backend/app/security.py`
implements PBKDF2 password verification and HS256 JWTs. User definitions and
the signing secret are environment configuration; no credentials belong in
documentation.

`/api/v1/health` and `/api/v1/auth/token` are public. `/api/v1/auth/me` and data
endpoints require a bearer token. Admin authorization protects triggers,
on-demand quality runs, and issue updates. Paginated endpoints commonly return
`{items,total,limit,offset}`. Errors use
`{error:{code,message,request_id,details}}`.

| Method and route | Purpose and main response |
|---|---|
| `GET /api/v1/overview` | Actual aggregate counts and pipeline success-rate percentage |
| `GET /api/v1/pipelines` | Paginated pipeline definitions |
| `GET /api/v1/pipelines/{pipeline_id}` | Pipeline detail |
| `GET /api/v1/pipelines/{pipeline_id}/runs` | Paginated run history, optional status |
| `GET /api/v1/pipelines/runs/{run_id}` | Run detail |
| `GET /api/v1/pipelines/runs/{run_id}/tasks` | Paginated task attempts; empty page if no mapped Airflow run |
| `GET /api/v1/pipelines/errors` | Paginated failed runs |
| `POST /api/v1/pipelines/{pipeline_id}/trigger` | Admin-only trigger of configured existing DAG |
| `GET /api/v1/ingestion/sources` and `/sources/{source_id}` | Source configuration with secrets redacted |
| `POST /api/v1/ingestion/runs` | Admin-only ingestion DAG trigger |
| `GET /api/v1/ingestion/batches`, `/batches/{batch_id}` | Batch history/detail |
| `GET /api/v1/ingestion/rejected-records` | Rejected record page |
| `GET /api/v1/ingestion/watermarks` | Watermark page |
| `GET /api/v1/datasets`, `/datasets/{name}`, `/datasets/{name}/statistics` | Catalogue, fields/count, and current row count/update time |
| `GET /api/v1/quality/rules`, `/rules/{rule_key}` | Configured rule catalogue |
| `GET /api/v1/quality/checks`, `/checks/{run_id}`, `/statistics` | Check history, run detail/results, aggregate counts |
| `POST /api/v1/quality/checks` | Admin-only on-demand quality run; requires dataset/layer and sometimes batch ID |
| `GET /api/v1/observability/observations`, `/freshness`, `/volumes`, `/schemas/{dataset}`, `/pipeline-trends` | Persisted monitoring history and summary records |
| `GET /api/v1/issues`, `/issues/{issue_id}` | Issue list/detail with status/severity/dataset filters |
| `PATCH /api/v1/issues/{issue_id}` | Admin-only issue lifecycle update |
| `GET /api/v1/airflow/health`, `/dags`, `/dags/{dag_id}`, `/dags/{dag_id}/runs`, `/dags/{dag_id}/runs/{run_id}/tasks` | Allowlisted Airflow reads; returns explicit unavailability errors |
| `POST /api/v1/airflow/dags/{dag_id}/runs` | Admin-only allowlisted DAG trigger |
| `GET /api/v1/cdc/connectors`, `/consumer`, `/events`, `/topics`, `/health` | Connector, consumer, event, topic and health status |
| `GET /api/v1/lineage?dataset=...`, `/lineage/transformations` | Persisted dataset graph and transformation history |

The routes above were confirmed in the v1 router and endpoint modules. No
planned endpoint was added solely to satisfy the UI plan. Complete query,
filter, and response details are in [api_reference.md](./api_reference.md).

## 15. React dashboard

The current frontend keeps most page/layout code in `frontend/src/App.tsx`.
`frontend/src/main.tsx` mounts the app; `frontend/src/services/api.ts` is the
shared API client; `frontend/src/index.css` holds themes, layout, tables, and
responsive styles. The UI has routes for Overview, Pipelines, Ingestion,
Datasets, Data Quality, Observability, Issues, CDC Monitoring, Data Lineage,
and Settings.

| Page | API data used | Important limitation |
|---|---|---|
| Overview | Overview, pipeline trends, quality statistics, batches, issues | Manual refresh currently reloads only the summary query |
| Pipelines | Definitions, run history, latest run tasks, trigger | Trigger is shown for viewers too; backend rejects unauthorized calls |
| Ingestion | Sources, batches, rejected records | Does not currently call the supported ingestion-trigger endpoint |
| Datasets | Catalogue and selected dataset detail | Catalogue does not expose a direct storage-layer status |
| Data Quality | Rules, checks, statistics | Does not start an on-demand check from this UI |
| Observability | Freshness, volumes, pipeline trends | Does not display schema history or general observations yet |
| Issues | Issue list and status PATCH | Admin actions shown conditionally; uses a fixed dashboard note |
| CDC Monitoring | Connectors, consumer, topics, events | Does not call CDC health endpoint; lag may be unavailable |
| Data Lineage | Persisted graph for selected dataset | Graph is only as complete as persisted batch/transformation history |
| Settings | Local theme and displayed API URL | No backend settings endpoint |

JWTs are stored in browser `sessionStorage`, which is accessible to same-origin
JavaScript and therefore exposed to XSS. A production deployment should prefer
secure HttpOnly cookies and appropriate CSRF protection. This frontend currently
has no tests/test script; a successful Vite production build verifies type
checking and bundling, not user flows or live API integration.

## 16. Docker and local execution

The default Compose stack now contains:

| Service | Published port | Health/dependency behavior |
|---|---|---|
| `postgres` | `${POSTGRES_PORT:-5432}:5432` | `pg_isready`; API waits for this health check. |
| `api` | `${BACKEND_PORT:-8000}:8000` | Applies SQL migrations before Uvicorn; health check probes `/health`; mounts local `storage`. |
| `frontend` | `${FRONTEND_PORT:-5173}:80` | Nginx serves the compiled dashboard, waits for API health, and proxies `/api/` and `/health` to `api`. |

Compose's default network provides service-name DNS between containers; no
explicit network declaration is needed. The `storage` profile contains MinIO
(9000/9001); `airflow` contains a separate metadata PostgreSQL database,
initialization, webserver (8080), and scheduler; `cdc` contains Kafka (external
29092), Debezium Connect (8083), CDC database initialization, bootstrap, and
consumer. The prior named persistent volumes remain in use. Airflow/CDC
initialization and worker dependencies use health/completion conditions.

The Compose file and CI workflow YAML parsed and were statically checked in
this environment. Docker is not installed here, so image builds, Compose CLI
validation, container health, and service-to-service requests have **not** been
runtime-verified. A healthy API liveness probe does not by itself prove the
database is connected; inspect the `database.status` field in its response.

Core stack:

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
Invoke-RestMethod -Uri http://127.0.0.1:8000/health
Invoke-WebRequest -Uri http://127.0.0.1:5173/health | Select-Object StatusCode
```

Use the optional `storage`, `airflow`, and `cdc` profiles only when needed.
Deployment and integration-test commands are in [deployment.md](./deployment.md).
Avoid `docker compose down -v` unless you intend to delete persisted volumes.

## 17. Tests and verification

| Area | Test coverage found |
|---|---|
| Backend | API health/auth/protected-route, endpoint/error contracts, and selected service contracts |
| Ingestion | Paging, source failures/retries, upsert idempotency, rejected rows, watermark behavior, partial/interrupted cases |
| Orchestration | DAG definition/order/retry contract tests |
| Spark/dbt | Spark job and dbt project contract tests; live/integration tests are conditional |
| Data quality | Engine, rule, and persistence contracts; PostgreSQL persistence test is opt-in; pipeline monitor persistence has a regression test |
| CDC | Parser, processor, monitoring, commit-order tests using fakes; no live broker/connector proof |
| Frontend | No frontend test files or test script; production build and manual browser navigation/responsive checks run for this task |

The full `python -m pytest -q` run returned 88 passing tests and 4 skips. Ruff
passed across the application/test packages. `npm run build` passed TypeScript
and Vite bundling, with a warning that the main JavaScript chunk exceeds 500 kB.
Browser navigation reached all dashboard routes and the 390px mobile layout
had no horizontal overflow. Database-backed pages showed the actual API error
because PostgreSQL was disconnected; this is not a successful data dashboard
or end-to-end pipeline verification. Docker is unavailable, and live
PostgreSQL, Airflow, Spark JDBC/dbt, Kafka/Debezium, and MinIO integration remain
unverified.

## 18. Failure handling and recovery notes

| Failure | Existing behavior and caveat |
|---|---|
| PostgreSQL unavailable | API database exceptions become sanitized 503 responses; database-dependent UI pages display errors. Health reports disconnected/degraded. |
| Source extraction fails | Batch/run is marked failed; watermark does not advance. Source/API adapters may retry transient fetch errors. |
| Invalid row | Row is rejected/quarantined, counters and rejection metadata are stored; batch may be `partial`; watermark is not advanced. |
| Spark transform fails | Airflow task reports failure; derived output can be retried/rebuilt; Bronze is retained. Verify the configured environment and task retry policy. |
| dbt run/test fails | Airflow task fails and later dependent tasks do not proceed; existing quality records remain separate from dbt's process output. |
| Airflow unavailable | API integration endpoints surface unavailable/rejected errors; they do not fake a successful trigger. |
| Kafka unavailable | CDC health/topics can report unavailable; a live event path needs broker/connect and PostgreSQL configured. |
| CDC event repeatedly fails | Consumer seeks/retries the same offset and can block later records in that partition; retry is not capped. Malformed-event DLQ is different from transient processing retries. |
| Quality rule fails | Result/issue persists first; configured blocking severity may then fail the Airflow gate. |
| Pipeline health persistence | Fixed in `QualityRepository`: pipeline-layer runs persist observations without a dataset schema snapshot; a regression test covers the behavior. |

## 19. Glossary

| Term | Simple meaning | Project example |
|---|---|---|
| ETL | Extract, transform, then load data | Python source ingestion validates rows before upserting |
| ELT | Extract and load first, transform in the destination | dbt transforms Spark snapshots inside PostgreSQL |
| Batch processing | Process a bounded set of records together | One ingestion batch has counters, status, and a batch ID |
| Incremental load | Process only records after a remembered cursor | Composite timestamp/key watermark |
| CDC | Capture committed row changes continuously/as events | PostgreSQL logical changes via Debezium and Kafka |
| Watermark | Remember the extraction position | `dataops.ingestion_watermarks` |
| Idempotency | Repeating work does not create unintended duplicate effects | Upsert and immutable batch/object handling |
| Medallion | Organize data by refinement stage | Bronze raw, Silver cleaned, Gold analytical |
| Data lake | Object/file storage for data files | Local or MinIO Parquet paths |
| Data warehouse | Structured analytical tables | `warehouse` and dbt mart schemas |
| Parquet | Columnar binary data format | Bronze/Silver/Gold object parts |
| Partition | Divide data by key/range to organize/parallelize | Date/batch object path; Spark execution partitions |
| Orchestration | Coordinate work order, retries, and schedules | Airflow DAGs |
| DAG | Directed acyclic graph of tasks | `full_data_pipeline` |
| Distributed processing | Process partitions across Spark executors | Bronze-to-Silver Spark job |
| DataFrame | Distributed table abstraction in Spark | Spark input and transformed records |
| Fact table | Measures at a declared event grain | Order/payment facts |
| Dimension table | Descriptive entity attributes | Customer/product dimensions |
| Data quality | Rule-based assessment of records | Completeness/validity rules in YAML |
| Data observability | Historical signals about data/system behavior | Freshness, volume, schema and task observations |
| Schema drift | Change in structure or types over time | Persisted schema snapshots |
| Data lineage | Record of where output data came from | Transformation run and batch lineage tables |
| Consumer lag | Difference between produced and consumed Kafka positions | CDC health check, if broker/group data is available |
| API | Contracted interface between programs | FastAPI JSON endpoints |
| CI/CD | Automated checking/building after changes | Backend Pytest/Ruff and frontend build workflows are present; deployment remains manual |

## 20. Interview preparation

See [interview_preparation.md](./interview_preparation.md) for 30-second,
2-minute, and 5-minute project explanations and implementation-based questions.

## 21. Confirmed gaps and improvement opportunities

### Confirmed by source inspection

- The frontend does not consume every existing backend route: ingestion trigger,
  quality run trigger, Airflow health, CDC health, schema snapshots, general
  observations, and transformation history are examples.
- The pipeline trigger action is visible to viewers, though backend
  authorization still rejects viewer requests.
- The overview refresh action refreshes only the summary fetch, not every query.
- The frontend stores the JWT in `sessionStorage`; no HttpOnly-cookie flow is
  implemented.
- Root `.env` is not automatically Vite's env file when Vite runs from
  `frontend`; configure Vite separately.
- No frontend test runner or frontend automated tests are configured.
- Docker, container startup, and the same-origin Nginx-to-API proxy were not runtime-verified because Docker is unavailable in this environment.
- CDC consumer retry of a transiently failing event is unbounded and can block
  its partition.
- CDC messages do not automatically pass through the general quality engine.

### Not verified or conditional

- Current database migration state, source row data, and live database
  constraints. The local API health check currently reports PostgreSQL
  disconnected.
- Airflow scheduler/API and task execution against configured credentials.
- Spark execution on the intended Windows/Java/runtime combination.
- dbt model output against a populated PostgreSQL instance.
- MinIO connectivity and object durability in a running profile.
- Kafka/Debezium delivery, restart recovery, and DLQ delivery end to end.
- Production security controls, capacity, and performance.

### Reasonable next improvements

Add automated frontend tests; hide or disable admin actions for viewers;
refresh all overview resources together;
move browser authentication to secure cookies if deploying beyond a local
demo; configure production debug/logging and rate limiting; and add explicit
bounded retry/dead-letter handling for repeatedly failing CDC events.

## Related documentation

- [Architecture](./architecture.md)
- [Database guide](./database_guide.md), [database design](./database_design.md), and [data dictionary](./data_dictionary.md)
- [Pipeline documentation](./pipeline_documentation.md)
- [Orchestration](./orchestration.md)
- [Spark](./spark.md), [dbt](./dbt.md), and [Spark/dbt architecture](./spark_dbt_architecture.md)
- [Quality rules](./quality_rules.md), [data quality](./data_quality.md), and [observability](./data_observability.md)
- [CDC architecture](./cdc_architecture.md), [Debezium setup](./debezium_cdc.md), and [CDC operations](./cdc_operations.md)
- [Backend architecture](./backend_architecture.md), [API reference](./api_reference.md), and [API setup](./api_setup.md)
- [Frontend architecture](./frontend_architecture.md), [dashboard pages](./dashboard_pages.md), and [frontend setup](./frontend_setup.md)
