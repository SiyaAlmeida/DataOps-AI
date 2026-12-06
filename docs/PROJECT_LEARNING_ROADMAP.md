# DataOps AI Project Learning Roadmap

Follow these stages in order. Run services only when the stage needs them; the
full Compose stack is optional and resource intensive. Do not copy secrets into
notes or source control. The referenced paths are repository-relative.

## Stage 1: Architecture and repository map

- **Understand:** data source -> ingestion -> object storage/warehouse ->
  transformations -> quality/observability -> API -> dashboard. Understand
  that batch and CDC are separate paths.
- **Read first:** `docs/MASTER_PROJECT_GUIDE.md`,
  `docs/architecture.md`, `docs/source_file_inventory.md`.
- **Study:** `backend/app/main.py`, `backend/app/api/v1/router.py`,
  `ingestion/run.py`, `orchestration/dags/full_data_pipeline_dag.py`.
- **Sequence:** sketch the components and mark which are always needed and
  which are optional profiles.
- **Exercise:** explain one record's journey without naming any component that
  the repository does not actually use.
- **Check yourself:** Which service stores business rows? Which stores Parquet?
  Which service coordinates task order? Does Compose start the UI/API?

## Stage 2: Database and synthetic data

- **Understand:** source schema, primary/foreign keys, business tables,
  metadata tables, migrations, and deterministic test data.
- **Read first:** `infrastructure/postgres/001_initial_schema.sql`,
  `scripts/init_database.py`, `scripts/generate_data.py`,
  `ingestion/generators/ecommerce.py`, `docs/database_design.md`.
- **Study:** `initialize_database`, `main`, `EcommerceDataGenerator`,
  `GenerationConfig`, `insert_dataset`, `upsert_dataset`.
- **Sequence:** apply migrations, generate initial data, inspect source rows,
  run `scripts/verify_database.py`.
- **Exercise:** trace `orders.customer_id` to its customer foreign key and
  describe what the verification script does when an invalid reference is
  attempted.
- **Check yourself:** Which migration creates each schema? Which script
  creates rows? Which tables are operational metadata rather than business
  entities?

## Stage 3: Python ingestion

- **Understand:** source adapters and a common runner contract.
- **Read first:** `ingestion/run.py`, `ingestion/config/source_config.py`,
  `ingestion/loaders/base_loader.py`, `ingestion/sources/`.
- **Study:** `IngestionRunner.run` and each source's extraction method.
- **Sequence:** source configuration -> adapter -> extracted row/rejection ->
  validation -> target writer -> metadata finalization.
- **Exercise:** use the CLI with a small configured dataset and inspect its
  batch, counters, and any rejections.
- **Check yourself:** Which adapters are present? Where are API retries? Where
  are source records normalized?

## Stage 4: Batch, incremental loading, and recovery

- **Understand:** full versus incremental load, composite cursor, tie-breaker,
  idempotent upsert, partial status, and safe cursor advancement.
- **Read first:** `ingestion/loaders/base_loader.py`,
  `ingestion/loaders/upsert.py`, `ingestion/watermark/watermark_manager.py`,
  `ingestion/metadata/ingestion_tracker.py`.
- **Study:** cursor read/write, `IngestionRunner.run`, record validation and
  upsert functions, and Airflow's `_ingest` adapter.
- **Sequence:** inspect prior watermark -> extract sorted page -> validate ->
  upsert accepted rows -> record rejected rows -> decide whether cursor may
  advance.
- **Exercise:** repeat an unchanged input and compare database values and
  counters. Then create one invalid record and observe the partial result and
  retained cursor.
- **Check yourself:** Why is a timestamp alone insufficient when two records
  share it? What prevents unchanged rows from being rewritten? What happens to
  an Airflow retry of a prior partial batch?

## Stage 5: Bronze, Silver, and Gold

- **Understand:** raw retention, cleaned batch outputs, analytics, object
  layout, lineage, and why different processing paths exist.
- **Read first:** `storage/object_store.py`,
  `processing/python/bronze/writer.py`,
  `processing/python/silver/pipeline.py`,
  `processing/python/gold/pipeline.py`,
  `docs/spark_dbt_architecture.md`.
- **Study:** Parquet `write_records`/`read_records`, Bronze flush, and the
  Python Silver/Gold `run` methods.
- **Sequence:** find a Bronze object -> see how its batch is identified -> find
  its Silver output and lineage -> locate the separate Gold publisher.
- **Exercise:** use the object-store API to list a dataset's Bronze parts and
  describe their partition path.
- **Check yourself:** Which layers are immutable? Which can be rebuilt?
  Is legacy Python Gold the same target as the Airflow Spark/dbt path?

## Stage 6: Airflow

- **Understand:** DAG, task, dependency, schedule, retry policy, operators,
  and task-attempt persistence.
- **Read first:** `orchestration/dags/full_data_pipeline_dag.py`,
  `orchestration/dags/_common.py`, `orchestration/tasks/pipeline_tasks.py`,
  `orchestration/config/default_args.py`, `docs/orchestration.md`.
- **Study:** DAG dependency declarations, task builder/operator construction,
  action dispatch, and execution tracking.
- **Sequence:** parse DAG -> follow one task edge -> follow its action to its
  Python/Spark/dbt adapter -> find task-attempt metadata.
- **Exercise:** draw the sequence of `full_data_pipeline` and identify which
  tasks set retries to zero.
- **Check yourself:** Does Airflow itself transform records? Which DAG runs by
  default? Which monitoring DAG is manual by default?

## Stage 7: PySpark

- **Understand:** SparkSession, DataFrames, lazy transformations/actions,
  partitions, batch processing, JDBC, and rejected records.
- **Read first:** `processing/spark/jobs/bronze_to_silver.py`,
  `processing/spark/utils/`, `docs/spark.md`.
- **Study:** main job entry point, batch selection, transformation functions,
  Parquet writing, lineage recording, JDBC snapshot publishing.
- **Sequence:** list Bronze objects -> group by batch -> read/transform ->
  write Silver/rejections -> record lineage -> publish typed snapshot.
- **Exercise:** run a small configured batch with the documented Spark
  prerequisites and inspect its Silver output and `spark_silver` snapshot.
- **Check yourself:** What makes a Spark transformation lazy? Which operation
  forces output? How does full mode differ from skipping processed batches?

## Stage 8: dbt

- **Understand:** declared sources, `ref`, model dependency graph,
  materializations, tests, and target schemas.
- **Read first:** `processing/dbt/dbt_project.yml`,
  `processing/dbt/models/sources.yml`, `processing/dbt/models/`,
  `processing/dbt/macros/`, `docs/dbt.md`.
- **Study:** source declarations, staging/intermediate/mart SQL, schema macro,
  CDC overlay macro, and test definitions.
- **Sequence:** `spark_silver` source -> staging -> intermediate -> marts ->
  test results -> Airflow/quality integration.
- **Exercise:** trace `fact_orders` through its `ref` dependencies and state
  its row grain.
- **Check yourself:** Where are models materialized? How does a dbt test result
  reach project quality history? Does the integration rerun dbt tests?

## Stage 9: Data quality

- **Understand:** YAML rules, dataset/layer filtering, rule results, run
  persistence, issue deduplication, and blocking gates.
- **Read first:** `data_quality/configurations/rules.yml`,
  `data_quality/engine/quality_engine.py`,
  `data_quality/engine/repository.py`,
  `data_quality/integrations/airflow_quality.py`.
- **Study:** `QualityEngine.run`, `QualityRepository.persist_run`,
  `_upsert_issue`, `update_issue`.
- **Sequence:** load records/rules -> evaluate -> persist results/observations
  -> upsert issue -> optionally block Airflow.
- **Exercise:** run an allowed quality check on a small dataset and trace one
  result through the check-run and issue records.
- **Check yourself:** Is issue persistence before or after a blocking exception?
  Which statuses are legal? Does CDC call this engine?

## Stage 10: Data observability

- **Understand:** freshness age, volume metrics, schema snapshots, task health,
  and historical observations.
- **Read first:** `data_quality/engine/observability.py`,
  `data_quality/engine/pipeline_monitor.py`,
  `orchestration/dags/pipeline_health_monitoring_dag.py`,
  `backend/app/api/v1/endpoints/observability.py`.
- **Study:** `observe`, `monitor_pipeline`, persistence calls, and API queries.
- **Sequence:** calculate metric -> persist observation/snapshot -> API reads
  latest/history -> dashboard displays it.
- **Exercise:** inspect actual persisted metrics and API response values, then
  determine whether they are current or historical.
- **Check yourself:** What table stores observations? Why is the current
  `pipeline` monitor persistence path defective under migration 006?

## Stage 11: Kafka and Debezium

- **Understand:** logical replication, Kafka Connect, topics, partitions,
  consumer offsets, receipts, at-least-once delivery, tombstones, and DLQ.
- **Read first:** `infrastructure/kafka/postgres-connector.json`,
  `infrastructure/kafka/init_cdc.sql`,
  `streaming/debezium/event_parser.py`,
  `streaming/processors/cdc_processor.py`,
  `streaming/kafka/consumer.py`,
  `streaming/processors/cdc_repository.py`.
- **Study:** `parse_event`, `CdcProcessor.process`, `_process_poll`,
  `persist_event`, and `streaming/monitoring.py`.
- **Sequence:** source commit -> logical slot/connector -> topic record ->
  parse/validate -> Bronze + DB transaction -> Kafka next-offset commit.
- **Exercise:** in an isolated configured environment, perform one INSERT and
  verify the event ledger, current-state row, and offset. Follow the documented
  CDC procedure.
- **Check yourself:** Why is delivery not exactly once? What does a delete
  tombstone represent? What happens if a poison event keeps failing?

## Stage 12: FastAPI

- **Understand:** ASGI app, routers, dependencies, Pydantic validation,
  SQLAlchemy connections, error envelopes, JWT authentication, and roles.
- **Read first:** `backend/app/main.py`, `backend/app/api/v1/router.py`,
  `backend/app/api/v1/endpoints/`, `backend/app/security.py`,
  `backend/app/api/dependencies.py`, `backend/app/database.py`.
- **Study:** one GET route, one admin-only POST/PATCH route, `current_user`,
  `require_admin`, `get_connection`, and error handlers.
- **Sequence:** request -> middleware -> router/auth dependency -> endpoint ->
  query/service -> JSON or sanitized error.
- **Exercise:** log in using local configured credentials and call `/auth/me`;
  compare a viewer request to an admin-only action.
- **Check yourself:** Which routes are public? What format do paginated routes
  use? Where are passwords stored?

## Stage 13: React frontend

- **Understand:** Vite entry point, router, shared shell, page state, API client,
  `sessionStorage`, charts, table/status components, and empty/error/loading
  behavior.
- **Read first:** `frontend/src/main.tsx`, `frontend/src/App.tsx`,
  `frontend/src/services/api.ts`, `frontend/src/index.css`,
  `frontend/package.json`, `docs/dashboard_pages.md`.
- **Study:** login submit, protected route, `apiRequest`, `useFetch`, Overview
  and one details page.
- **Sequence:** browser route -> page fetch -> authenticated request -> API
  error or payload -> rendered state.
- **Exercise:** use browser dev tools to trace the Overview endpoint calls and
  compare one KPI with the actual response. Do not treat database-unavailable
  errors as zero values.
- **Check yourself:** Where is the bearer token stored? What happens on 401?
  Which backend endpoints are not currently used by UI pages?

## Stage 14: Docker and deployment

- **Understand:** Compose profiles, service DNS, port mapping, health checks,
  persistent volumes, environment variables, and separate app processes.
- **Read first:** `docker-compose.yml`, `.env.example`, `.dockerignore`,
  `.gitignore`, `docs/frontend_setup.md`, `docs/api_setup.md`.
- **Study:** service profile declarations, depends-on/health conditions,
  volumes, and published ports.
- **Sequence:** start PostgreSQL -> initialize schema/data -> start API -> start
  Vite -> add optional storage/Airflow/CDC services only if needed.
- **Exercise:** run the core path, inspect `docker compose ps`, API health, and
  Vite response; then stop services without deleting volumes.
- **Check yourself:** Does Compose run FastAPI or Vite? What does `down -v`
  remove? Which profiles add Airflow, MinIO, or CDC?

## Final capstone

Trace a single order record from its source table through its batch watermark,
Bronze object, Silver transform, dbt model, quality/observability metadata,
API response, and dashboard. Mark each step that requires a live dependency
that you have not actually run. Explain at least one failure scenario and how
the system recovers or where it currently has a gap.
