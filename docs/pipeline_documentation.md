# Medallion Pipeline Operations

## Data flow

```mermaid
flowchart LR
    SRC[CSV / JSON / PostgreSQL / REST] --> ING[Phase 3 ingestion]
    ING --> BRONZE[Immutable Bronze Parquet]
    BRONZE --> SILVER[Silver normalize, validate, deduplicate]
    SILVER -->|valid| SOUT[Silver Parquet]
    SILVER -->|invalid / duplicate / FK failure| QUAR[Silver rejected Parquet]
    SOUT --> GOLD[Gold facts, dimensions and marts]
    GOLD --> PARQ[Gold Parquet snapshot]
    GOLD --> PG[PostgreSQL warehouse schema]
    ING --> META[dataops ingestion metadata]
    SILVER --> LINEAGE[dataops transformation lineage]
    GOLD --> LINEAGE
```

## Bronze

The ingestion runner passes every extracted source record—including connector parse rejections—to `BronzeBatchWriter` before Silver validation. Each record envelope stores the unmodified decoded payload and source locator, source type, ingestion time, dataset, and batch ID. Objects use:

`bronze/<dataset>/ingestion_date=YYYY-MM-DD/batch_id=<uuid>/part-00000.parquet`

Local filesystem storage is the default (`MEDALLION_STORAGE_BACKEND=local`, root `storage`). Set the backend to `minio` to use the configured MinIO endpoint, bucket, and credentials. Bronze writes reject an existing object key; a rerun obtains a new ingestion batch ID rather than overwriting history.

## Silver

Silver applies the configured source dataset field contract: snake-case column names, timestamp/UUID/numeric/boolean conversion, required and unknown-field checks, and normalized category/status labels. It checks the source foreign keys against already-cleaned Silver dimensions/entities. Duplicate primary keys are reduced to the latest `updated_at`; the discarded duplicate version is preserved under `silver/rejected_<dataset>` with a reason. Every invalid record remains in a rejected Parquet file with original values, locator, and explanation. No invalid row is silently removed.

Silver files retain ingestion date and source batch partitions. Incremental mode selects Bronze batch objects without a completed Silver lineage entry; `--full` deliberately reprocesses them. Output partition names are deterministic per Bronze batch, so retrying the same batch replaces only derived Silver output, never Bronze.

## Gold

Gold reads the current Silver datasets, deduplicates by source primary key and latest update, constructs dimensions and facts, and computes independent-grain marts. It publishes the complete snapshot to both Parquet and PostgreSQL. Warehouse replacement is transactional and dependency-ordered; a failed database transaction rolls back. The next run rebuilds from Silver.

Gold is intentionally a deterministic full snapshot in this phase rather than row-level incremental SQL. Silver is incremental by source batch; Gold recomputes from the current Silver snapshot to correctly propagate dimension changes and aggregations. Both layers are idempotent.

## Metadata and recovery

Ingestion runs/batches store extraction counts and status. Transformation runs store layer, read/write/reject counts, timing and errors; lineage rows associate Silver/Gold outputs with ingestion batch IDs. `partial` indicates preserved rejected records. Only succeeded or partial batches are marked processed by the default incremental Silver selector. A failed Silver run has no completed lineage row and can be retried. Bronze remains readable after any downstream failure.

## Commands (Windows PowerShell)

From the repository root:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
python -m scripts.init_database
docker compose --profile storage up -d postgres minio
# Set MEDALLION_STORAGE_BACKEND=minio in .env before running the commands below.

# Run a configured source ingestion; it writes Bronze as part of the ingestion batch.
python -m ingestion.run --source postgres --dataset customers --mode full

# Transform all not-yet-processed Bronze batches to Silver, then build Gold.
python -m processing.python.run_transformation --layer all

# Reprocess Silver batches or build the Gold snapshot again.
python -m processing.python.run_transformation --layer silver --full
python -m processing.python.run_transformation --layer gold

pytest ingestion\tests processing\tests backend\tests
```

Switch to local Parquet without MinIO by setting `MEDALLION_STORAGE_BACKEND=local`. For MinIO, set `MEDALLION_STORAGE_BACKEND=minio` in `.env`, then configure `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `MINIO_BUCKET`, and `MINIO_SECURE`.

## Inspection SQL

```sql
SELECT dataset_name, source_layer, target_layer, status,
       records_read, records_written, records_rejected,
       started_at, finished_at, error_detail
FROM dataops.transformation_runs
ORDER BY started_at DESC LIMIT 25;

SELECT dataset_name, source_batch_id, source_layer, target_layer, output_path
FROM dataops.transformation_batch_lineage
ORDER BY created_at DESC LIMIT 25;

SELECT sales_date, order_count, item_quantity, gross_revenue
FROM warehouse.mart_daily_sales
ORDER BY sales_date DESC LIMIT 30;

SELECT month_start, order_count, gross_revenue, average_order_value
FROM warehouse.mart_monthly_revenue
ORDER BY month_start DESC;

SELECT product_id, units_sold, order_count, item_revenue
FROM warehouse.mart_product_performance
ORDER BY item_revenue DESC LIMIT 20;
```

Use `pyarrow.parquet.read_table(<file>).to_pylist()` or the CLI object store reader to inspect a local Parquet object. MinIO objects can be read using the same store API.

## Airflow orchestration

The Airflow adapters call these same ingestion and transformation classes; they do not reimplement their data logic. The ingestion task writes its committed batch to Bronze, and the next Airflow step validates that batch's objects and count. DAG schedules, task dependencies, retries, application execution records, health monitoring, UI access, and Docker Compose commands are documented in [orchestration.md](./orchestration.md).
