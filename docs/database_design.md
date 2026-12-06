# DataOps AI Database Design

## PostgreSQL namespaces

- `source`: operational e-commerce source entities created by `infrastructure/postgres/001_initial_schema.sql`.
- `dataops`: source/dataset/pipeline/batch/watermark/rejection metadata plus transformation lineage and Airflow application-level execution records from migrations 002–004.
- `warehouse`: Gold dimensions, facts, and aggregate marts from migration 003.

Run all versioned DDL in order using `python -m scripts.init_database`. Scripts are idempotent and do not drop existing user data.

## Gold dimensional tables and grain

| Table | Grain | Primary key | Key measures / purpose |
|---|---|---|---|
| `warehouse.dim_customers` | One current customer | `customer_id` | Customer descriptive attributes |
| `warehouse.dim_products` | One current product | `product_id` | Product descriptive attributes and list cost/price |
| `warehouse.dim_date` | One calendar day | `date_key` (`YYYYMMDD`) | Calendar, month, quarter, weekday attributes |
| `warehouse.fact_orders` | One row per order | `order_id` | Order totals, item count and quantity; revenue reporting anchor |
| `warehouse.fact_payments` | One row per payment attempt | `payment_id` | Payment amount/status/method |
| `warehouse.fact_inventory` | One inventory source snapshot | `inventory_id` | On-hand and reserved quantities at snapshot date |
| `warehouse.fact_shipments` | One shipment | `shipment_id` | Carrier and delivery timestamps |
| `warehouse.fact_returns` | One return request | `return_id` | Returned quantity and refund amount by order/product/date |
| `warehouse.mart_daily_sales` | One calendar day | `sales_date` | Orders and order-grain gross revenue |
| `warehouse.mart_monthly_revenue` | One month | `month_start` | Orders, order-grain gross revenue, average order value |
| `warehouse.mart_product_performance` | One product | `product_id` | Units sold, distinct orders, item-line revenue |
| `warehouse.mart_customer_purchasing` | One customer | `customer_id` | Order count, lifetime order revenue, average order value |
| `warehouse.mart_payment_status` | One payment status | `status` | Payment count and payment amount (not sales revenue) |
| `warehouse.mart_inventory_summary` | One product and warehouse | `(product_id, warehouse_code)` | Snapshot on-hand/reserved/available quantity |
| `warehouse.mart_return_analysis` | One return status | `status` | Return count, quantity, and refund amount |

`fact_orders.total_amount` is the revenue measure for daily, monthly, and customer purchasing summaries. Cancelled orders remain in `fact_orders` for audit, but are excluded from sales, customer purchasing, and product performance aggregates. Sales marts are aggregated from non-cancelled orders without joining payments or order items, preventing fanout and double-counting. Product performance uses non-cancelled order-item line totals. Payment amount is reported only in payment-specific facts and summaries.

Inventory inputs are current snapshots, not a movement ledger. The mart reports stock position and does not infer unavailable historical movements.

## Lineage tables

`dataops.transformation_runs` records layer, transformation, status, counts, timing, and error detail. `dataops.transformation_batch_lineage` associates output objects to the source ingestion batch and layer. Failed transformations do not create completed lineage records. Successful and partial Silver runs record batch lineage to support idempotent incremental execution.

## Airflow application records

Migration 004 keeps Airflow's internal scheduler database separate and adds only application-level records to `dataops`:

- `dataops.airflow_task_executions`: one row per DAG/task/attempt, including DAG run ID, retry number, linked ingestion batch where available, timestamps, duration, processed count, status, and error.
- `dataops.airflow_health_monitor_runs`: one persisted completed health scan summary and its observed event count. A failed scan is visible as a failed row in `airflow_task_executions`.
- `dataops.airflow_health_events`: actual failed runs/tasks, retries, stale work, long-running work, or overdue scheduled-run observations linked to a health scan.

Airflow task records reference `dataops.ingestion_batches` when a task has a batch ID. These tables do not duplicate Airflow's scheduler/task state; they provide queryable application-level lineage and operational context.

## Data quality and observability records

Migration 006 adds the following to the existing `dataops` schema:

- `quality_rules`: rule definitions last observed by the engine (the active YAML remains the source of configuration).
- `quality_check_runs`: dataset/layer execution summary, optional source batch/native pipeline run, external Airflow execution reference, status, counts, duration, and errors.
- `quality_check_results`: per-rule severity/status, checked/passed/failed counts, failure percentage, thresholds, metrics, and bounded failure samples.
- `quality_issues`: actionable issue lifecycle. A partial unique index allows only one open/acknowledged issue per fingerprint; recurring detections update occurrence count/details rather than duplicate issues.
- `dataset_observations`: historical freshness, volume, schema, and pipeline metrics.
- `dataset_schema_snapshots`: schema JSON and fingerprint per dataset/layer.

Quality history references native UUIDs when present. Airflow's textual DAG/run identifier is stored separately in `pipeline_execution_ref`, since it is not a `dataops.pipeline_runs` UUID. Batch and pipeline foreign keys use `ON DELETE SET NULL`; rule results and issues use rule foreign keys to retain referential integrity.

## CDC metadata and current state

Migration 007 adds the CDC-specific tables:

- `dataops.cdc_connectors`: connector type, last observed status, status payload, and failure detail.
- `dataops.cdc_consumer_status`: consumer group heartbeat, lifecycle status, processed/rejected/duplicate counters, and last error.
- `dataops.cdc_consumer_offsets`: highest persisted input offset per consumer group/topic/partition. The Kafka group commit is the next offset to read.
- `dataops.cdc_events`: one receipt per Kafka `(topic, partition, offset)`, with event ID, source dataset/operation/key, source time, result, Bronze object path, and error detail. The unique coordinate constraint complements the primary event ID key.
- `dataops.cdc_current_state`: latest insert/update/snapshot row or delete tombstone per source dataset and serialized primary key. Source timestamp and LSN prevent stale events from replacing newer state.

Raw before/after images, key bytes, source metadata, and original Debezium envelope remain in immutable CDC Bronze Parquet; the metadata ledger stores pointers and coordination state rather than copying the full event. The existing `dataops.dataset_observations` table receives CDC processing/health observations. CDC uses the existing `source`, `spark_silver`, and `dbt` data paths without modifying batch ingestion metadata contracts.
