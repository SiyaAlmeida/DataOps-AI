# PySpark Processing

## Purpose and boundaries

PySpark is an optional execution engine for Bronze-to-Silver processing. It reads the existing immutable Bronze Parquet envelopes, applies the dataset contracts in `ingestion/config/source_config.py`, and writes cleaned and rejected Parquet records to Silver. The existing Python transformation path remains available and is not removed.

Spark is configured for a small local executor by default (`local[2]`, two shuffle partitions, and bounded driver/executor memory). Python 3.12, PySpark 4.0.1, and Java 17 or 21 are the intended versions. Run only one Spark/Airflow job at a time on a 16 GB development machine.

## Modules

- `processing/spark/config/spark_config.py` creates the configured Spark session.
- `processing/spark/jobs/bronze_to_silver.py` processes batches in dataset dependency order, records lineage, and publishes typed current Silver snapshots for dbt.
- `processing/spark/jobs/silver_transformations.py` and `processing/spark/transformations/` define validation and normalization rules.
- `processing/spark/utils/spark_helpers.py` handles Parquet paths, schemas, JDBC settings, and lineage helpers.
- `storage/object_store.py` supplies the existing local/MinIO object-store interface.

Spark transformations normalize names and types, validate required fields and domain constraints, check foreign keys, and separate invalid or duplicate records into `rejected_<dataset>` output. The original Bronze record is not rewritten. Silver is stored by dataset, ingestion date, and batch ID, so historical Silver batches are retained. Rerunning a batch replaces only that batch's Silver output; lineage skips already completed batches unless `--full` is supplied.

After processing, Spark builds a current-state view of the Silver history for dbt: one row per configured primary key, choosing the greatest `updated_at` and using serialized record content as a deterministic tie-breaker. It writes that snapshot to PostgreSQL schema `spark_silver`; this is separate from the historical Silver Parquet files and the existing `warehouse` schema. The JDBC driver is resolved by Spark using `SPARK_JDBC_PACKAGE` (default `org.postgresql:postgresql:42.7.7`).

## Install and execute

From the project root in PowerShell:

```powershell
python -m pip install -r requirements-spark.txt
python -m scripts.init_database
python -m ingestion.run --source postgres --dataset customers --mode full
python -m processing.spark.jobs.bronze_to_silver --dataset customers
```

The source batch must already exist in Bronze. Process all configured datasets in dependency order with:

```powershell
python -m processing.spark.jobs.bronze_to_silver
```

Force a replay of a dataset's Bronze batches (the corresponding Silver batch output is replaced):

```powershell
python -m processing.spark.jobs.bronze_to_silver --dataset customers --full
```

Spark JDBC needs working PostgreSQL credentials from the project environment. Local Spark uses the configured local or MinIO object-store backend. Do not start the optional Airflow stack merely to run a standalone Spark job.

## Tests and Windows note

Run the unit/regression suites with:

```powershell
python -m pytest processing\tests orchestration\tests ingestion\tests -q
```

The Spark test also creates a local session and reads/writes a small Parquet dataset when PySpark, a supported Java runtime, and the Windows Hadoop utilities are available. Native Windows PySpark may require `HADOOP_HOME` to point to a compatible Hadoop distribution containing `bin\winutils.exe`; PySpark's installed package does not include that executable. In this environment the test reached Spark startup but could not initialize Hadoop because `winutils.exe` was unavailable. Use WSL2 or the Linux Airflow container for a reliable Spark runtime rather than creating or downloading an unverified utility binary.

The container-based option, when Docker is available and the image builds for the host architecture, is:

```powershell
docker compose up -d postgres
python -m scripts.init_database
docker compose --profile airflow up -d --build
docker compose exec airflow-webserver airflow dags list-import-errors
```

The Airflow profile includes Java, PySpark, and dbt and is resource-bounded. ARM64 image-build/runtime compatibility still needs to be verified on the target Docker Desktop installation.
