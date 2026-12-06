# DataOps AI Source File Inventory

This is a focused inventory of application-owned files: source modules,
database definitions, configs, tests, and docs. Installed dependencies,
bytecode, caches, build outputs, and vendored files are excluded. Empty
`__init__.py` files and `.gitkeep` directory markers are noted as placeholders,
not described as implemented functionality.

The filesystem census found 302 workspace file entries after excluding
dependency directories, caches, bytecode, and the main `dist`/`target`/logs
outputs. This count includes `.gitkeep` markers and the ignored local
environment file; the environment file's contents are not documented. The
count is not a claim that every line of every file was reviewed. The detailed
static review covered the application subsystems listed here; runtime status
and test evidence are summarized in the [Master Project Guide](./MASTER_PROJECT_GUIDE.md).

## Root and scripts

| File | Role and main symbols |
|---|---|
| `README.md` | Project summary, setup commands, phase walkthroughs, and docs links. |
| `.env.example` | Names/defaults for backend, database, auth, integrations, storage, Spark/dbt, quality, and frontend settings; values are examples, not deployable secrets. |
| `docker-compose.yml` | Default PostgreSQL/API/frontend stack plus optional storage, Airflow, and CDC profiles. |
| `backend/Dockerfile` | FastAPI image, runtime dependencies, and project source. |
| `frontend/Dockerfile`, `frontend/nginx.conf` | Production frontend build and same-origin API/health proxy. |
| `.github/workflows/backend.yml`, `.github/workflows/frontend.yml` | Backend test/lint and frontend build workflows. |
| `requirements-dev.txt`, `requirements-dbt.txt`, `requirements-spark.txt`, `requirements-streaming.txt` | Python dependency groups for development and optional subsystems. |
| `backend/requirements.txt` | Runtime API/database/auth dependency manifest. |
| `.gitignore`, `.dockerignore` | Exclude local secrets, generated data, caches, and unnecessary build context. |
| `scripts/init_database.py` | `initialize_database` reads numbered PostgreSQL migrations in order and runs statements transactionally. |
| `scripts/generate_data.py` | `main`, `_parse_args`, `_load_existing_context`, `_write_corrupted_batches`; creates initial/incremental/update fixtures and isolated corrupt JSONL files. |
| `scripts/verify_database.py` | `verify_database` counts source rows, detects selected orphan references, and tests FK rejection inside a savepoint. |

## Database and infrastructure

| File | Role |
|---|---|
| `infrastructure/postgres/001_initial_schema.sql` | Creates `source`, `warehouse`, and `dataops`; source entities and initial pipeline/source/dataset metadata. |
| `infrastructure/postgres/002_ingestion_metadata.sql` | Adds ingestion counters, watermark/context/error metadata, rejection details, and partial status. |
| `infrastructure/postgres/003_medallion_warehouse.sql` | Transformation lineage and legacy warehouse dimensions/facts/marts. |
| `infrastructure/postgres/004_airflow_orchestration.sql` | Airflow task execution and health monitor records. |
| `infrastructure/postgres/005_spark_silver.sql` | Creates the Spark current-state schema. |
| `infrastructure/postgres/006_data_quality_observability.sql` | Quality rules/runs/results/issues and dataset observations/schema snapshots. |
| `infrastructure/postgres/007_kafka_cdc.sql` | CDC connectors, consumer state/offsets, event ledger, and current-state overlay. |
| `infrastructure/kafka/init_cdc.sql` | Replication login/grants and publication initialization for source tables. |
| `infrastructure/kafka/postgres-connector.json` | Debezium PostgreSQL connector template and topic/delete behavior. |
| `storage/object_store.py` | `ParquetObjectStore` local/MinIO backend; safe paths, Parquet read/write/list/download, immutable Bronze, derived batch/layer deletion. |
| `infrastructure/docker/.gitkeep`, `infrastructure/minio/.gitkeep`, `infrastructure/monitoring/.gitkeep`, `infrastructure/postgres/.gitkeep`, `infrastructure/kafka/.gitkeep` | Directory markers; not executable definitions. |

## Ingestion

| File | Role and important symbols |
|---|---|
| `ingestion/run.py` | CLI: `parse_args`, `create_source`, `main`; connects a configured adapter to the runner and Bronze sink. |
| `ingestion/config/source_config.py` | `DatasetSpec`, `DATASETS`, `get_dataset`; entity fields, required fields, keys, watermark metadata. |
| `ingestion/loaders/base_loader.py` | `IngestionRunner.run`, `BronzeRecordSink`, `_is_after_cursor`; extraction/validation/upsert/reject/cursor orchestration. |
| `ingestion/loaders/full_load.py` | `FullLoad.run`; full-mode facade. |
| `ingestion/loaders/incremental_load.py` | `IncrementalLoad.run`; incremental mode and lookback forwarding. |
| `ingestion/loaders/postgres.py` | `insert_dataset`, `upsert_dataset`; validated table writes and row insert helpers. |
| `ingestion/loaders/upsert.py` | `_identifier`, `upsert_record`; identifier-checked record-level upsert. |
| `ingestion/sources/base_connector.py` | `SourceRecord`, `SourceRejection`, `RecordSource`, `SourceConfigurationError`; shared adapter contract and rejection representation. |
| `ingestion/sources/postgres_source.py` | `PostgresSource.records`, `_cast_for`; ordered, chunked source query with watermark. |
| `ingestion/sources/csv_source.py` | `CsvSource.records`; streamed CSV rows and structural rejects. |
| `ingestion/sources/json_source.py` | `JsonSource.records`, `_array_records`, `_jsonl_records`, `_record`; JSON/JSONL decode and row rejects. |
| `ingestion/sources/api_source.py` | `ApiSource.records`, `_fetch`, `_at_path`, `_with_query`, `_safe_url`; REST pagination, configured watermark query, bounded retries. |
| `ingestion/validation/record_validator.py` | `RecordValidationError`, `validate_record`, `_convert`; field checks and scalar conversion. |
| `ingestion/watermark/watermark_manager.py` | `cursor_from_record`, `cursor_order`, `apply_lookback`; composite cursor semantics. |
| `ingestion/watermark/watermark_repository.py` | `WatermarkRepository`; load/store cursor JSON in `dataops.ingestion_watermarks`. |
| `ingestion/metadata/ingestion_tracker.py` | `IngestionTracker.start`, `reject`, `progress`, `finish`; pipeline/batch lifecycle and persisted counters. |
| `ingestion/utils/logging_config.py` | `JsonLogFormatter`, `configure_logging`; structured ingestion log setup. |
| `ingestion/generators/ecommerce.py` | `GenerationConfig`, `EcommerceDataGenerator.generate_initial/generate_incremental/generate_updates`, `record_counts`; synthetic business records. |
| `ingestion/generators/data_quality.py` | `generate_corrupted_batches`; deliberately invalid fixtures for quality exercises. |
| `ingestion/tests/test_ingestion_engine.py` | Adapter, upsert, reject, watermark, interruption/retry tests. |
| `ingestion/tests/test_generators.py` | Generator consistency, update, and corrupt-fixture tests. |
| `ingestion/**/__init__.py` | Package markers/exports; no additional pipeline stage by virtue of the marker alone. |

## Processing and dbt

### Python transformations

| File | Role and important symbols |
|---|---|
| `processing/python/run_transformation.py` | `main`; Python transformation CLI. |
| `processing/python/bronze/writer.py` | `BronzeBatchWriter.write`, `flush`; buffers raw records and writes immutable batch Bronze objects. |
| `processing/python/common/transformation_tracker.py` | `TransformationTracker`; persists transformation runs/lineage and checks processed batches. |
| `processing/python/silver/transform.py` | `standardize_columns`, `clean_record`, `transform_batch`; column and row normalization/validation. |
| `processing/python/silver/pipeline.py` | `SilverPipeline.run`; Python Silver path. |
| `processing/python/gold/analytics.py` | `TABLE_ORDER`, `build_gold`; in-memory Gold model builders. |
| `processing/python/gold/pipeline.py` | `SOURCE_TO_GOLD`, `GoldPipeline.run`; Python Silver-to-Gold path with lineage. |
| `processing/python/gold/warehouse.py` | `WarehousePublisher.publish`; publishes legacy `warehouse.*` tables. |

### Spark

| File | Role and important symbols |
|---|---|
| `processing/spark/config/spark_config.py` | `spark_settings`, `create_spark_session`; runtime settings and session factory. |
| `processing/spark/jobs/bronze_to_silver.py` | `transform_batch`, `_latest_snapshot`, `run`, `_publish_postgres_snapshot`, `main`; batch processing, Silver Parquet, lineage, JDBC snapshot. |
| `processing/spark/jobs/silver_transformations.py` | Schema/type and validation constants/helpers: `FOREIGN_KEYS`, `STATUSES`, `AMOUNT_FIELDS`, `expected_columns`, `source_field_type`. |
| `processing/spark/transformations/customers.py` | `EMAIL_PATTERN`; customer email constraint constant. |
| `processing/spark/transformations/products.py` | `PRODUCT_FOREIGN_KEYS`; product foreign-key mapping (currently empty). |
| `processing/spark/transformations/orders.py` | Order status and order/item FK mappings. |
| `processing/spark/transformations/payments.py` | Payment status and FK mappings. |
| `processing/spark/transformations/inventory.py` | Inventory product FK mapping. |
| `processing/spark/utils/spark_helpers.py` | Parquet path/writer, JDBC config, and lineage helpers: `local_parquet_paths`, `write_spark_parquet`, `spark_field_type`, `postgres_jdbc_settings`, `start_lineage`, `finish_lineage`. |
| `processing/tests/test_medallion.py` | Bronze, Python Silver/Gold, lineage, object-store, and publisher tests. |
| `processing/tests/test_spark_jobs.py` | Spark configuration and conditional transformation/Parquet tests. |

### dbt

| File(s) | Role |
|---|---|
| `processing/dbt/dbt_project.yml` | Project paths, target model schemas, materialization configuration. |
| `processing/dbt/profiles.yml`, `profiles.yml.example` | PostgreSQL profile and example; connection data is environment-based. |
| `processing/dbt/.user.yml` | Local dbt user configuration file present in the workspace; not an application model. |
| `processing/dbt/run_dbt.py` | `run_dbt`, `main`; invokes dbt commands and surfaces failures. |
| `processing/dbt/macros/generate_schema_name.sql` | Returns configured custom schema names. |
| `processing/dbt/macros/cdc_overlay.sql` | Current-state CDC overlay and incremental delete handling. |
| `processing/dbt/models/sources.yml` | `ecommerce` sources in `spark_silver` and tests. |
| `processing/dbt/models/schema.yml` | Column, accepted-value, and relationship tests. |
| `processing/dbt/models/staging/stg_customers.sql`, `stg_products.sql`, `stg_orders.sql`, `stg_order_items.sql`, `stg_payments.sql` | Five staging models for cleaning/casts/normalization; each uses the CDC overlay macro. |
| `processing/dbt/models/intermediate/int_order_item_totals.sql`, `int_order_details.sql`, `int_customer_orders.sql` | Item totals per order, joined order details, and non-cancelled customer order aggregates. |
| `processing/dbt/models/marts/dim_customers.sql`, `dim_products.sql` | Customer and product dimensions. |
| `processing/dbt/models/marts/fact_orders.sql`, `fact_payments.sql` | Incremental order/payment facts with CDC update/delete handling. |
| `processing/dbt/models/marts/sales_summary.sql`, `customer_purchasing_summary.sql`, `payment_status_summary.sql` | Daily sales, customer purchasing, and payment-status summaries. |
| `processing/dbt/tests/assert_no_negative_order_amounts.sql`, `assert_valid_payment_status.sql` | Singular SQL tests returning invalid rows. |
| `processing/tests/test_dbt_project.py` | Conditional dbt parsing/model-count, error propagation, opt-in DB integration tests. |
| `processing/dbt/**/.gitkeep` | Markers for model/macro/test folders, not additional models. |

## Orchestration

| File | Role and important symbols |
|---|---|
| `orchestration/dags/_common.py` | `pipeline_params`, `task`, `make_dag`; shared parameters, operator and DAG defaults. |
| `orchestration/dags/full_data_pipeline_dag.py` | Full source-to-Gold DAG with validation and quality gates. |
| `orchestration/dags/source_ingestion_dag.py` | Source check, ingestion, and Bronze verification DAG. |
| `orchestration/dags/bronze_ingestion_dag.py` | Finds a recent batch and checks Bronze. |
| `orchestration/dags/bronze_to_silver_dag.py` | Spark transform and Silver checks. |
| `orchestration/dags/silver_to_gold_dag.py` | Spark snapshot refresh, dbt run/tests, Gold checks. |
| `orchestration/dags/pipeline_health_monitoring_dag.py` | Airflow health scan and pipeline observation. |
| `orchestration/dags/cdc_health_monitoring_dag.py` | CDC health check; manual by default. |
| `orchestration/tasks/pipeline_tasks.py` | Source/ingestion/transform/quality/health action adapters; `stable_batch_id`, `_ingest`, `_validate_ingestion`, `_validate_bronze`, `_run_spark`, `_run_dbt`, `run_task`. |
| `orchestration/tasks/execution_tracker.py` | `TaskExecutionTracker.start/finish`; task-attempt persistence. |
| `orchestration/config/default_args.py` | `default_args`, `configured_schedule`; retry/timeout defaults and schedule parsing. |
| `orchestration/scripts/init_airflow.py` | `run`, `main`; initializes Airflow metadata and configured admin. |
| `orchestration/scripts/airflow_start.sh` | Creates/configures a Fernet key and execs the supplied Airflow command. |
| `orchestration/Dockerfile` | Airflow image configuration with Java/Spark/dbt dependencies and project files. |
| `orchestration/tests/test_dag_definitions.py` | DAG parse/ID, ordering, and retry policy tests. |
| `orchestration/tests/test_pipeline_tasks.py` | Task adapters, persistence, stable IDs, source/Bronze and quality tests. |
| `orchestration/**/.gitkeep` | Directory markers only. |

## Data quality

| File | Role and important symbols |
|---|---|
| `data_quality/run.py` | `main`; CLI loads data and invokes quality checks. |
| `data_quality/manage_issues.py` | `main`; issue lifecycle CLI. |
| `data_quality/configurations/rules.yml` | Versioned YAML catalog of configured rules. |
| `data_quality/engine/models.py` | `QualityResult`, `build_result`; rule result and threshold status. |
| `data_quality/engine/quality_engine.py` | `load_rule_config`, `QualityEngine.run`; runs rules, observation, persistence and optional alerting. |
| `data_quality/engine/rule_executor.py` | `execute_rule`; dispatches configured rule types. |
| `data_quality/engine/repository.py` | `QualityRepository.persist_run`, `_upsert_issue`, `update_issue`; transactional results/issues/observations/schema snapshot. |
| `data_quality/engine/source_reader.py` | `load_dataset`, `load_related_records`; reads source and configured medallion/Gold data. |
| `data_quality/engine/observability.py` | `observe`, `infer_schema`; freshness, volume, and schema comparisons. |
| `data_quality/engine/pipeline_monitor.py` | `monitor_pipeline`; aggregates Airflow task attempts and writes pipeline health without a dataset schema snapshot. |
| `data_quality/rules/completeness.py` | `not_null`. |
| `data_quality/rules/uniqueness.py` | `unique` single/composite key checks. |
| `data_quality/rules/validity.py` | `evaluate`; email/phone/numeric/enum/conditional-required/timestamp rules. |
| `data_quality/rules/consistency.py` | `foreign_key`, `timestamp_consistency`. |
| `data_quality/rules/business_rules.py` | E-commerce reconciliation/domain rules for orders, prices, items, inventory, payment dates, and returns. |
| `data_quality/integrations/airflow_quality.py` | `run_quality_check`; invokes engine and applies blocking severity after persistence. |
| `data_quality/integrations/dbt_quality.py` | `persist_dbt_test_results`; converts existing dbt test artifacts. |
| `data_quality/integrations/spark_quality.py` | `rejection_result`; summarizes Silver rejects. |
| `data_quality/integrations/notifications.py` | `notify`, `_send_email`; optional webhook and SMTP delivery. |
| `data_quality/utils/quality_helpers.py` | Record unwrap, decimal/timestamp parsing, stable-key utilities. |
| `data_quality/tests/test_quality_engine.py` | Rule execution/persistence contract, rule coverage, reader mappings. |
| `data_quality/tests/test_pipeline_monitor.py` | Pipeline-monitor persistence without an incompatible schema snapshot. |
| `data_quality/tests/test_quality_postgres.py` | Opt-in PostgreSQL persistence, issue deduplication and lifecycle. |
| `data_quality/tests/test_quality_rules.py` | Rule, domain, threshold, freshness/volume/schema behavior. |
| `data_quality/tests/test_external_integrations.py` | dbt artifact normalization and Airflow quality gate behavior. |
| `data_quality/anomaly_checks/__init__.py`, `data_quality/checks/__init__.py`, `data_quality/profiling/__init__.py`, `data_quality/reconciliation/__init__.py` | Scaffold-only packages; no implementation was found in the audit. |

## Streaming CDC

| File | Role and important symbols |
|---|---|
| `streaming/bootstrap.py` | `main`; ensures topics, registers connector, waits for connector readiness. |
| `streaming/run_consumer.py` | `_database_url`, `main`; constructs DB/Kafka dependencies and starts standalone consumer. |
| `streaming/monitoring.py` | `check_cdc_health` and connector/broker/consumer/lag helpers; records health observations. |
| `streaming/kafka/kafka_config.py` | `bootstrap_servers`, `consumer_config`, `cdc_topics`; environment-backed Kafka settings. |
| `streaming/kafka/consumer.py` | `CdcConsumer.run`, `_process_poll`; poll, process, commit-after-success, seek/retry. |
| `streaming/kafka/producer.py` | JSON serializer/deserializer and producer factory. |
| `streaming/kafka/topic_manager.py` | `managed_topics`, `ensure_topics`; managed topic provisioning. |
| `streaming/debezium/connector_config.py` | Connector name, register/update/status, CLI. |
| `streaming/debezium/event_parser.py` | `parse_event`, `malformed_event`; validates Debezium envelope and event operation. |
| `streaming/processors/cdc_processor.py` | `CdcProcessor.process`; parse, deduplicate, Bronze, malformed DLQ, repository persistence. |
| `streaming/processors/cdc_repository.py` | `CdcRepository.persist_event`, `record_duplicate`, `record_error`; event receipt/current state/offsets/counters/observations. |
| `streaming/processors/event_transformer.py` | `canonical_record_key`, `current_state_change`; state changes including deletes. |
| `streaming/storage/bronze_writer.py` | `CdcBronzeWriter.write_event`; immutable CDC Parquet envelope writer. |
| `infrastructure/kafka/init_cdc.sql` | Replication permissions and publication. |
| `infrastructure/kafka/postgres-connector.json` | Declarative connector settings. |
| `streaming/tests/test_event_parser.py` | Event operation, snapshot/tombstone, malformed/key behavior. |
| `streaming/tests/test_cdc_processing.py` | Fake-backed persistence ordering, duplicate/DLQ, commit/retry and state tests. |
| `streaming/tests/test_monitoring.py` | Mocked health persistence and lag tests. |
| `streaming/consumers/__init__.py`, `streaming/producers/__init__.py` | Empty placeholders; implementations are under `streaming/kafka/`. |

## Backend API

| File | Role and important symbols |
|---|---|
| `backend/app/main.py` | FastAPI app, CORS, router mount, request/error handlers, root/health. |
| `backend/app/config.py` | `Settings`, `get_settings`; environment config, DB URI, CORS parsing. |
| `backend/app/database.py` | Engine/session, `get_connection`, `get_db`, DB connectivity check. |
| `backend/app/security.py` | Password hash/verify, configured users, JWT create/decode, hash CLI. |
| `backend/app/dependencies.py` | Shared database/settings re-exports. |
| `backend/app/api/dependencies.py` | `current_user`, `require_admin`, bearer dependency. |
| `backend/app/api/v1/router.py` | Public health/auth routes and protected data route grouping. |
| `backend/app/api/v1/endpoints/auth.py` | Token issue and authenticated identity endpoint. |
| `backend/app/api/v1/endpoints/health.py` | Versioned health route. |
| `backend/app/api/v1/endpoints/overview.py` | SQL aggregate overview and success percentage. |
| `backend/app/api/v1/endpoints/pipelines.py` | Pipeline/run/task/error read routes and admin trigger. |
| `backend/app/api/v1/endpoints/ingestion.py` | Sources, ingestion trigger, batches, rejects, watermarks. |
| `backend/app/api/v1/endpoints/datasets.py` | Dataset metadata/detail/statistics. |
| `backend/app/api/v1/endpoints/quality.py` | Rules, checks, check details/statistics. |
| `backend/app/api/v1/endpoints/observability.py` | Observation, freshness, volume, schema, pipeline trend reads. |
| `backend/app/api/v1/endpoints/issues.py` | Issue list/detail and admin lifecycle changes. |
| `backend/app/api/v1/endpoints/airflow.py` | Airflow health/DAG/run/task proxy and allowlisted trigger. |
| `backend/app/api/v1/endpoints/cdc.py` | Connector/consumer/event/topic/health routes. |
| `backend/app/api/v1/endpoints/lineage.py` | Dataset graph and transformation history. |
| `backend/app/services/query_service.py` | `page`, `one`, recursive secret redaction. |
| `backend/app/services/airflow_service.py` | Synchronous Airflow client, integration errors, DAG allowlist. |
| `backend/app/schemas/common.py` | Pagination/error/token/ingestion/issue request schemas. |
| `backend/app/middleware/request_context.py` | Request ID validation/generation, response header, request log. |
| `backend/tests/test_api_v1.py` | Mocked auth/API/error/authorization contracts. |
| `backend/tests/test_health.py` | Root and health response structure. |
| `backend/app/models/__init__.py`, `backend/app/repositories/__init__.py`, `backend/app/utils/__init__.py` | Placeholder package areas; no implementations were found there. |

## Frontend

| File | Role and important symbols |
|---|---|
| `frontend/src/main.tsx` | React `StrictMode` and root mount. |
| `frontend/src/App.tsx` | `Login`, `useFetch`, `Status`, `Card`, `Panel`, `Table`, page components, `Shell`, `Protected`, route tree. Current pages are in this file. |
| `frontend/src/services/api.ts` | `ApiError`, `apiRequest`, `api`; API base, bearer header, JSON/error parsing, 401 token cleanup. |
| `frontend/src/index.css` | Dark/light theme variables, layout, charts/tables, responsive rules. |
| `frontend/src/vite-env.d.ts` | Vite import-meta environment declarations. |
| `frontend/vite.config.ts` | React Vite plugin and `127.0.0.1:5173` development server. |
| `frontend/tailwind.config.js`, `postcss.config.js` | Tailwind content paths and PostCSS plugin configuration. |
| `frontend/tsconfig.json`, `frontend/index.html` | TypeScript project settings and browser document root. |
| `frontend/package.json` | Runtime/build dependencies; scripts are `dev`, `build`, `preview`; no test command. |
| `frontend/package-lock.json` | npm lockfile for reproducible frontend dependency resolution. |
| `frontend/src/components/.gitkeep`, `hooks/.gitkeep`, `layouts/.gitkeep`, `pages/.gitkeep`, `services/.gitkeep`, `types/.gitkeep`, `utils/.gitkeep`, `frontend/public/.gitkeep` | Placeholders; there are no separate component/page/hook implementations in these folders. |
| Frontend tests | No frontend test files or test runner were found; CI runs a test script only if one is configured. |

## Existing documentation

The repository already includes focused documentation. The main operational
references are:

| Document | Subject |
|---|---|
| `docs/architecture.md` | System architecture and technology rollout. |
| `docs/database_design.md`, `docs/data_dictionary.md` | Schemas, tables, and data definitions. |
| `docs/database_guide.md` | Migration-backed table keys, relationships, and writer/reader paths. |
| `docs/pipeline_documentation.md` | Pipeline data flow and commands. |
| `docs/orchestration.md` | Airflow configuration and verification. |
| `docs/spark.md`, `docs/dbt.md`, `docs/spark_dbt_architecture.md` | Spark jobs, dbt models, and their connection. |
| `docs/data_quality.md`, `docs/quality_rules.md`, `docs/data_observability.md` | Rule engine, configured checks, and monitoring. |
| `docs/kafka_setup.md`, `docs/debezium_cdc.md`, `docs/cdc_architecture.md`, `docs/cdc_operations.md` | Broker/connector setup and CDC behavior/operations. |
| `docs/backend_architecture.md`, `docs/api_reference.md`, `docs/api_setup.md` | Backend design, endpoint contract, and setup. |
| `docs/frontend_architecture.md`, `docs/dashboard_pages.md`, `docs/frontend_setup.md` | UI design, page-to-API mapping, and local setup. |
| `docs/deployment.md` | Environment configuration, local/Compose startup, CI, tests, troubleshooting, and verification boundaries. |

The new
[Master Project Guide](./MASTER_PROJECT_GUIDE.md) ties them together; it does
not replace these detailed operational references.

## Scope and audit notes

- GitHub Actions workflows are now present for the backend and frontend; they
  run the standard Pytest/Ruff and npm build checks, not optional live-service
  integration tests.
- The root `tests/` directories contain only package markers. Real tests are in
  the backend and subsystem test folders listed above.
- Generated dependencies such as `frontend/node_modules`, caches, bytecode,
  built frontend output, and Spark/dbt generated outputs are intentionally not
  inventoried.
- The root `.env` was used for local setup during prior work but its contents
  are intentionally excluded from this guide and inventory.
