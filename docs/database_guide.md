# DataOps AI Database Guide

This guide is based on `infrastructure/postgres/001_initial_schema.sql` through
`007_kafka_cdc.sql` and the writers/readers found in the repository. It
distinguishes tables declared by migrations from tables created dynamically by
Spark/dbt. It does not claim that migrations have been applied to the current
local database.

## Database layers in plain language

- **`source`**: e-commerce business records.
- **`dataops`**: pipeline, batch, quality, monitoring, lineage, and CDC
  bookkeeping.
- **`warehouse`**: legacy Python Gold output created by migration 003.
- **`spark_silver`**: schema provisioned by migration 005; Spark creates its
  per-dataset snapshot tables through JDBC.
- **`dbt_staging`, `dbt_intermediate`, `dbt_marts`**: dbt model output schemas,
  configured in the dbt project rather than declared as fixed tables by
  migrations 001-007.

`scripts/init_database.py` applies numbered SQL files in lexical order.
`scripts/generate_data.py` generates source data; `ingestion/metadata/` and
`ingestion/watermark/` persist operational state; transform, quality, Airflow,
and CDC repositories write their own records.

## Source business tables

The ingestion dataset registry and `001_initial_schema.sql` define these
entities. Every entity uses a UUID `id` primary key unless otherwise noted.

| Table | Important fields and constraints | Relationship / primary use |
|---|---|---|
| `source.customers` | `id` PK, unique `email`, `full_name`, `phone`, `created_at`, `updated_at` | Parent of `orders`; generated and loaded by ingestion. |
| `source.products` | `id` PK, unique `sku`, `name`, `category`, `price`, `cost`, `is_active`, timestamps | Parent of `order_items` and `inventory`. |
| `source.orders` | `id` PK, `customer_id` FK, `status`, monetary components, `ordered_at`, timestamps | Customer -> many orders; parent of item/payment/shipment facts. |
| `source.order_items` | `id` PK, `order_id` FK, `product_id` FK, unique `(order_id, product_id)`, quantity and price/total fields | Joins each order to products; parent of `returns`. |
| `source.payments` | `id` PK, `order_id` FK, amount, method/status, `paid_at`, timestamps | One order may have payment attempts. |
| `source.inventory` | `id` PK, `product_id` FK, unique `(product_id, warehouse_code)`, on-hand/reserved quantities | Per-product warehouse inventory. |
| `source.shipments` | `id` PK, `order_id` FK, unique `tracking_number`, carrier/status, shipment/delivery times | Fulfilment record for an order. |
| `source.returns` | `id` PK, `order_item_id` FK, quantity, reason, status, refund/request fields | Return request references an order item. |

The ingestion runner writes configured target records using
`ingestion/config/source_config.py` and `ingestion/loaders/upsert.py`. A
`PostgresSource` may also read from a configured source database/schema/table;
the adapter is not inherently restricted to the same database used as the
target.

```mermaid
erDiagram
  CUSTOMERS ||--o{ ORDERS : places
  ORDERS ||--|{ ORDER_ITEMS : contains
  PRODUCTS ||--o{ ORDER_ITEMS : sold_as
  ORDERS ||--o{ PAYMENTS : paid_by
  PRODUCTS ||--o{ INVENTORY : stocked_as
  ORDERS ||--o{ SHIPMENTS : fulfilled_by
  ORDER_ITEMS ||--o{ RETURNS : returned_as
```

## `dataops`: ingestion and run metadata

Migration 001 declares base tables; migration 002 adds counters, watermark,
error/context, and rejection-locator fields.

| Table | Primary/foreign keys and important columns | Writers and readers |
|---|---|---|
| `dataops.data_sources` | PK `id`; unique `name`; source type and connection configuration | `IngestionTracker` creates/updates source identity; ingestion API reads the records with secret-like config redacted. |
| `dataops.datasets` | PK `id`; FK `data_source_id`; unique `(schema_name, table_name)`; name/schema/table/expected schema | `IngestionTracker` finds or creates dataset identity; dataset/ingestion/lineage APIs read it. |
| `dataops.pipelines` | PK `id`; unique `name`; description/configuration | Ingestion tracker resolves pipeline identity; pipeline API reads; trigger uses active pipeline config and its Airflow DAG mapping. |
| `dataops.pipeline_runs` | PK `id`; FK `pipeline_id`; status/timestamps, rows read/written, error/context; 002 adds rejected/skipped counts and `partial` state | Ingestion tracker starts/updates/finalizes; APIs and health monitor read. |
| `dataops.ingestion_batches` | PK `id`; FKs to data source, dataset, pipeline run; status/timing/counts; 002 adds mode, updated/skipped counts, watermarks, source context/error | Ingestion tracker writes lifecycle/counters; ingestion, lineage, Airflow, and quality paths read. |
| `dataops.ingestion_watermarks` | PK `id`; FK `dataset_id`; unique `(dataset_id, watermark_key)`; text `watermark_value` | `WatermarkRepository` reads/upserts the composite cursor. |
| `dataops.rejected_records` | PK `id`; FKs `ingestion_batch_id`, `dataset_id`; record key, JSON payload, reason; 002 adds `source_locator` | Ingestion tracker deletes prior run rejects when restarting a batch and inserts new rejects; ingestion API exposes inspection records. |

`dataops.ingestion_batches` and `dataops.pipeline_runs` are different
granularities: a pipeline run can coordinate work involving one or more
datasets/batches, while each batch describes loading one dataset/source scope.
Counters such as rows read, loaded, updated, skipped, and rejected should not
be treated as interchangeable.

## `dataops`: transformations and Airflow

Migration 003 defines transformation lineage. The Python
`TransformationTracker` reads processed-batch records and writes
transformation-run/lineage outcomes; the Spark job also records transformation
metadata.

| Table | Primary/foreign keys and important columns | Writers and readers |
|---|---|---|
| `dataops.transformation_runs` | PK `id`; FK `source_batch_id`; dataset, source/target layer, transformation name/status, rows read/written/rejected, timing/error | Transformation tracker and Spark job write; lineage API and retry logic read. |
| `dataops.transformation_batch_lineage` | PK `id`; FKs `transformation_run_id`, `source_batch_id`; unique `(transformation_run_id, dataset_name, target_layer)`; layer and output path | Transformation tracker/Spark write; lineage API and processed-batch checks read. |

Migration 004 stores application-level Airflow task and monitor records. These
are separate from Airflow's own scheduler metadata database.

| Table | Primary/foreign keys and important columns | Writers and readers |
|---|---|---|
| `dataops.airflow_task_executions` | PK `id`; FK `batch_id`; unique `(dag_id, dag_run_id, task_id, try_number)`; status, retry count, duration, processed count, error/context | `TaskExecutionTracker` writes/updates attempts; pipeline and observability APIs and health scans read. |
| `dataops.airflow_health_monitor_runs` | PK `id`; DAG run, start/finish, status, event count/error | Health scan writes each completed monitor run. |
| `dataops.airflow_health_events` | PK `id`; FK `monitor_run_id`; check type/severity, DAG/task references, observed time/details | Health scan writes detected conditions; monitoring/reporting reads them. |

## `warehouse`: legacy Python Gold

Migration 003 declares the warehouse tables below. `WarehousePublisher.publish`
republishes them transactionally using `TABLE_ORDER`. This is the Python Gold
path; it is not the same schema as dbt's marts.

| Table | Keys and purpose |
|---|---|
| `warehouse.dim_customers` | PK `customer_id`; customer names/email/timestamps. |
| `warehouse.dim_products` | PK `product_id`; SKU, product category/name, price/cost, active flag. |
| `warehouse.dim_date` | PK `date_key`; unique calendar date and calendar attributes. |
| `warehouse.fact_orders` | PK `order_id`; customer/date FKs; status, amounts, item/quantity totals. |
| `warehouse.fact_payments` | PK `payment_id`; order FK; status, method, amount, payment time. |
| `warehouse.fact_inventory` | PK `inventory_id`; product/date FKs; warehouse and quantity values. |
| `warehouse.fact_shipments` | PK `shipment_id`; order FK; carrier/status/timing. |
| `warehouse.fact_returns` | PK `return_id`; order/product/date FKs; return status/quantity/refund. |
| `warehouse.mart_daily_sales` | PK sales date; daily order/item counts and revenue components. |
| `warehouse.mart_monthly_revenue` | PK month start; order count, gross revenue, average order value. |
| `warehouse.mart_product_performance` | Product PK/FK; units, orders, item revenue. |
| `warehouse.mart_customer_purchasing` | Customer PK/FK; order/revenue metrics and first/last order times. |
| `warehouse.mart_payment_status` | PK status; payment count and amount. |
| `warehouse.mart_inventory_summary` | Composite PK `(product_id, warehouse_code)`; product FK; on-hand/reserved/available quantity. |
| `warehouse.mart_return_analysis` | PK status; return count, quantity, and refund amount. |

Facts have a declared grain. For example, `fact_orders` is one row per order
while order items are many rows per order. A join that expands the fact grain
must not be followed by blindly summing order-level amounts.

## `spark_silver` and dbt output schemas

Migration 005 creates the `spark_silver` schema but no fixed table definitions.
`processing/spark/jobs/bronze_to_silver.py` writes
`spark_silver.<dataset>` using JDBC overwrite based on configured dataset
fields. dbt declares reads for `customers`, `products`, `orders`,
`order_items`, and `payments`.

dbt model schemas `dbt_staging`, `dbt_intermediate`, and `dbt_marts` and their
tables are configured/created by dbt, not statically declared by migrations
001-007. Airflow Gold validation queries `dbt_marts.*`; that is separate from
the migration-003 `warehouse.*` tables.

## Quality and observability tables

Migration 006 defines the following. `QualityRepository.persist_run` is the
main persistence path; API readers are in `backend/app/api/v1/endpoints/`.

| Table | Keys and important columns | Writers/readers |
|---|---|---|
| `dataops.quality_rules` | PK `rule_key`; dataset, rule type, severity, configuration, enabled | Repository upserts rule definitions; YAML remains the source used by the engine; no direct application table reader was found in the audit. |
| `dataops.quality_check_runs` | PK `id`; optional batch/pipeline-run FKs; dataset, layer, status, execution reference | Repository writes; quality API list/detail, overview and pipeline monitor read. |
| `dataops.quality_check_results` | PK `id`; check-run FK with cascade; rule FK with restrict; unique `(check_run_id, rule_key)`; status/counts/thresholds/metrics | Repository writes; quality API detail/filter and overview read. |
| `dataops.quality_issues` | PK `id`; optional batch/pipeline/rule FKs; fingerprint, status, occurrence count, resolution notes/times; partial unique fingerprint for active open/acknowledged issues | Repository upserts and updates; issues API and overview read. |
| `dataops.dataset_observations` | PK `id`; optional batch/pipeline FKs; dataset/layer/metric/value/status/details/time; index on dataset/layer/metric/time | Quality/monitor adapters write; latest-volume helper and observability APIs read. |
| `dataops.dataset_schema_snapshots` | PK `id`; optional batch FK; dataset/layer/fingerprint/definition/time; unique `(dataset_name, layer, schema_fingerprint)`; layer check only permits source/bronze/silver/gold | Repository writes; latest-schema helper and observability APIs read. The `pipeline` monitor currently reaches this insert with a disallowed layer and rolls back. |

Rules are loaded from YAML. The `quality_rules` table is updated as part of
persisting outcomes but is not the config source used to choose rules.

## CDC tables

Migration 007's CDC tables do not declare foreign keys between one another or
to other tables. `CdcRepository` writes event, state, offset, counters, and
consumer status; monitoring persists connector status/observations; CDC API
reads current operational records.

| Table | Keys and important columns | Writers/readers |
|---|---|---|
| `dataops.cdc_connectors` | PK `connector_name`; status/topic prefix/connector state/last check | CDC health monitor writes; CDC API and overview active count read. |
| `dataops.cdc_consumer_status` | PK `consumer_group`; status/heartbeat/processed/rejected/duplicate counters/last error | `CdcRepository` lifecycle and counter methods write; health monitor and CDC API read. |
| `dataops.cdc_consumer_offsets` | Composite PK `(consumer_group, topic, partition_id)`; last processed offset/event/time | Repository records offsets; operations query can inspect it; no application reader was found in the audited code. |
| `dataops.cdc_events` | PK `event_id`; unique `(topic, partition_id, offset_id)`; dataset/operation/key/status/Bronze path/error | `CdcRepository.persist_event` writes; dedupe lookup and CDC API read. |
| `dataops.cdc_current_state` | Composite PK `(dataset_name, record_key)`; row JSON, deleted flag, source timestamp/position and Kafka coordinates | Repository applies guarded current-state changes; dbt CDC overlay macro reads it. |

## Important schema caveats

- Migration 005 creates the schema but Spark creates snapshot tables at runtime.
- dbt creates its model schemas and relations; the numbered SQL migrations do
  not enumerate every dbt model.
- The CDC group tables intentionally have no declared relational foreign keys.
- Pipeline health runs use the `pipeline` layer but are not dataset schema
  snapshots; `QualityRepository` skips snapshot inserts for that layer.
- Local migration status and actual data cardinalities were not verified; the
  API's configured PostgreSQL connection currently fails.

## Related code

- `scripts/init_database.py`: migration runner.
- `ingestion/metadata/ingestion_tracker.py`: source/dataset/pipeline/batch/reject lifecycle.
- `ingestion/watermark/watermark_repository.py`: watermark persistence.
- `processing/python/common/transformation_tracker.py`: Python transformation lineage.
- `orchestration/tasks/execution_tracker.py`: Airflow task-attempt persistence.
- `data_quality/engine/repository.py`: quality/issue/observation/schema persistence.
- `streaming/processors/cdc_repository.py`: event/current-state/offset persistence.
- `backend/app/api/v1/endpoints/`: API readers for persisted operational data.
