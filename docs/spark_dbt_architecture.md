# Spark and dbt Architecture

## Responsibility split

- **Ingestion** remains responsible for source extraction, validation, metadata, idempotent writes, and immutable raw Bronze batches.
- **PySpark** handles distributed Parquet processing from Bronze to batch-scoped Silver, including normalization, type/domain validation, duplicate handling, and referential checks. Rejected rows are persisted separately with their source values and reasons.
- **PostgreSQL `spark_silver`** is a typed current-state bridge for warehouse SQL. Spark chooses one latest Silver row per primary key using `updated_at` and a deterministic record-content tie-breaker. The historical, batch-partitioned Silver Parquet files remain intact.
- **dbt** applies SQL staging, intermediate aggregation, dimensional/fact modeling, and business summaries in the separate `dbt_staging`, `dbt_intermediate`, and `dbt_marts` schemas.
- **Airflow** coordinates the existing ingestion and Bronze checks with Spark, dbt, and validation tasks. Records and DataFrames are never passed through XCom.
- **Python transformations** remain supported and are not deleted. Their existing Gold tables remain in `warehouse`; the dbt models use separate schemas to avoid overwriting them.

```mermaid
flowchart LR
    SRC[CSV / JSON / PostgreSQL / REST] --> ING[Existing ingestion engine]
    ING --> META[dataops ingestion metadata]
    ING --> BRONZE[Immutable Bronze Parquet]
    BRONZE --> SPARK[PySpark validation and transforms]
    SPARK --> SILVER[Silver Parquet by dataset/date/batch]
    SPARK --> REJECT[Rejected Silver Parquet]
    SPARK --> SNAPSHOT[PostgreSQL spark_silver current snapshot]
    SNAPSHOT --> STG[dbt staging views]
    STG --> INT[dbt intermediate views]
    INT --> MARTS[dbt marts and incremental facts]
    SPARK --> LINEAGE[dataops transformation_runs]
    AIRFLOW[Airflow DAG] -. orchestrates .-> ING
    AIRFLOW -. orchestrates .-> SPARK
    AIRFLOW -. orchestrates .-> STG
    AIRFLOW -. orchestrates .-> MARTS
```

## Incremental and recovery behavior

1. Ingestion creates an immutable Bronze batch. An interrupted or retried run reuses the established ingestion metadata and idempotent batch behavior.
2. Spark checks transformation lineage by source batch and target layer. Already successful/partial Silver batches are skipped unless `--full` is requested.
3. During a batch replay, Spark replaces only that dataset/date/batch Silver output. It does not alter Bronze or other historical batches. Failure is recorded in transformation lineage and raised to the caller.
4. Spark publishes the latest current-state dataset into `spark_silver`. The snapshot has a deterministic primary-key winner across all retained Silver batches, avoiding duplicate keys when records were updated in later ingestion batches.
5. dbt incremental facts use `delete+insert` by unique ID and include the maximum existing `updated_at` timestamp to make equal-timestamp reruns safe. A dbt full refresh rebuilds those facts from the current `spark_silver` source.
6. Airflow task dependencies prevent dbt from running when Spark or Silver validation fails. Airflow task execution metadata records duration, status, and errors; dbt test failures fail the DAG run.

The Spark batch lineage and Airflow task metadata are separate: `dataops.transformation_runs` describes dataset movement and record counts, while `dataops.airflow_task_executions` records task attempts. The `spark_silver` bridge is a current-state database snapshot, not an additional historical layer.

## Run the phases independently

From the repository root in PowerShell, with PostgreSQL running, migrations applied, and `.env` populated:

```powershell
python -m pip install -r requirements-spark.txt -r requirements-dbt.txt
python -m scripts.init_database
python -m processing.spark.jobs.bronze_to_silver --dataset customers
python -m processing.dbt.run_dbt parse
python -m processing.dbt.run_dbt debug
python -m processing.dbt.run_dbt run
python -m processing.dbt.run_dbt test
```

The Spark command requires a Bronze batch for the selected dataset and valid PostgreSQL JDBC credentials. Run Spark for every configured dataset before building the full dbt project:

```powershell
python -m processing.spark.jobs.bronze_to_silver
python -m processing.dbt.run_dbt run
python -m processing.dbt.run_dbt test
```

To run the orchestrated path, start the optional Airflow profile and inspect DAG discovery:

```powershell
docker compose up -d postgres
python -m scripts.init_database
docker compose --profile airflow up -d --build
docker compose exec airflow-webserver airflow dags list
docker compose exec airflow-webserver airflow dags list-import-errors
```

Then trigger a run using the configured source and dataset:

```powershell
docker compose exec airflow-webserver airflow dags trigger full_data_pipeline `
  --conf '{"source":"postgres","dataset":"orders","mode":"incremental"}'
docker compose logs -f airflow-scheduler airflow-webserver
```

## Resource and platform constraints

The selected local combination is Python 3.12, PySpark 4.0.1, and Java 17/21, with small local Spark defaults. Spark is memory-intensive relative to the Python path; keep only the services required for the current phase running. The Docker profile is Linux-based and intended to avoid native Windows Hadoop utility issues, but image architecture/build compatibility must be checked on the actual Docker Desktop ARM64 host.

Native Windows Spark startup may require a compatible Hadoop `winutils.exe`. In this workspace, the JDK and PySpark were available, but a Spark integration run could not complete because the installed Spark distribution did not include `winutils.exe` and `HADOOP_HOME` was unset. WSL2/Linux is the practical standalone alternative. Docker, live PostgreSQL dbt execution, and Airflow execution were not available for verification in this environment.

See [spark.md](spark.md) for Spark-specific setup and [dbt.md](dbt.md) for dbt model and test details.
