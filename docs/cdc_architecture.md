# CDC Architecture and Delivery Semantics

## Flow and responsibilities

```mermaid
flowchart LR
    PG[PostgreSQL source tables] --> WAL[Logical WAL / publication]
    WAL --> DBZ[Debezium PostgreSQL connector]
    DBZ --> TOPICS[Kafka cdc.* topics]
    TOPICS --> CONSUMER[Standalone Python consumer]
    CONSUMER --> BRONZE[Immutable Bronze Parquet history]
    CONSUMER --> LEDGER[dataops.cdc_events and offsets]
    CONSUMER --> STATE[dataops.cdc_current_state]
    STATE --> OVERLAY[dbt staging current-state overlay]
    SNAPSHOT[spark_silver batch snapshot] --> OVERLAY
    OVERLAY --> MARTS[dbt facts and analytics marts]
    AIRFLOW[Airflow health DAG] -. monitors .-> DBZ
    AIRFLOW -. monitors .-> TOPICS
    AIRFLOW -. monitors .-> CONSUMER
```

- **PostgreSQL/Debezium** produce row-level change envelopes from the existing eight `source` tables. Debezium owns the replication slot and initial snapshot.
- **Kafka** retains event topics and provides independent offsets per consumer group. It is operated with a single broker for local development.
- **The consumer** is a separate long-running Compose service—not an Airflow task. It stores raw CDC event history in Bronze, records durable event receipts, and updates one JSONB current-state row per source primary key.
- **The current-state table** distinguishes deleted rows with `is_deleted=true`; it is not an edit to the source OLTP tables. Changes are guarded by source timestamp and LSN to reject stale arrivals. Kafka partition order plus the database receipt ledger makes redeliveries idempotent.
- **dbt** overlays CDC rows/deletions on the existing typed `spark_silver` snapshot in staging. Re-running dbt models makes the current state visible to marts. Incremental order/payment facts account for CDC updates and delete tombstones; no event is counted as a second business transaction.
- **Airflow** keeps its existing batch pipeline intact. Its optional, manual-by-default CDC health DAG checks connector/task status, broker topics, consumer heartbeat, and consumer lag and records metrics in the existing `dataops.dataset_observations` history.

## Bronze, offsets, and recovery

Each event is stored under `bronze/cdc_<dataset>/ingestion_date=YYYY-MM-DD/batch_id=<deterministic-event-uuid>/part-00000.parquet`. The object holds the original envelope plus before/after images, key, source metadata, operation, and topic/partition/offset. The deterministic immutable object key means a retry of the same Kafka coordinate reuses the same exact Bronze object.

Delivery is **at least once**, not exactly once. Processing order is:

1. Check the `dataops.cdc_events` receipt ledger for the deterministic event ID.
2. Write the immutable Bronze event (an identical retry is a no-op).
3. Persist the receipt, idempotent current-state change, and processed offset metadata in one PostgreSQL transaction.
4. For malformed events, successfully publish the base64-preserved event to `cdc.dlq` before persisting its rejected receipt.
5. Commit the Kafka offset synchronously only after all applicable writes succeed.

If the process stops before step 5, Kafka re-delivers the event. The event ledger prevents duplicate current-state application; the deterministic Bronze key avoids duplicate files. A crash after the DLQ publish but before the receipt may publish the same DLQ key again; consumers of the DLQ should deduplicate by `event_id`. The separate object store and PostgreSQL cannot share an atomic transaction, so this is deliberately not advertised as exactly-once.

The current-state overlay is a separate CDC Silver surface. It does not alter historical batch Silver Parquet. Batch Spark can still publish its typed `spark_silver` baseline; CDC current-state records override matching keys until dbt is rebuilt. Gold/DBT updates are not continuously triggered by the consumer.

## Metadata/observability

Migration 007 adds `dataops.cdc_connectors`, `cdc_consumer_status`, `cdc_consumer_offsets`, `cdc_events`, and `cdc_current_state`. Event receipts hold source event status, offsets, timestamps, rejection detail, and Bronze object path. Consumer status tracks processed/rejected/duplicate counts and last event/error. CDC event metrics (processed, rejected, duplicate, and latency) and scheduled health metrics are written to existing `dataops.dataset_observations`; there is no separate alert-history system.

See [debezium_cdc.md](debezium_cdc.md) for connector setup, and [cdc_operations.md](cdc_operations.md) for validation, replay, and failure recovery.
