# dbt Warehouse Transformations

## Role in the platform

dbt performs SQL-based warehouse transformations on the typed current-state snapshots published by Spark in PostgreSQL schema `spark_silver`. It does not read Parquet directly and it does not replace the existing Python Gold implementation. dbt writes to its own schemas so existing warehouse tables and Python outputs remain intact.

The project is in `processing/dbt`:

- `models/sources.yml` declares the Spark Silver tables and source-level key/relationship tests.
- `models/staging/` creates thin views for customers, products, orders, order items, and payments.
- `models/intermediate/` aggregates order-item measures before joining them to orders, avoiding row multiplication.
- `models/marts/` builds customer/product dimensions, order/payment facts, and daily sales, customer purchasing, and payment status summaries.
- `models/schema.yml` defines reusable not-null, uniqueness, accepted-value, and relationship tests.
- `tests/` contains SQL assertions for business constraints.
- `macros/generate_schema_name.sql` maps configured model schemas to dedicated database schemas.
- `profiles.yml.example` documents the environment-driven profile. `profiles.yml` uses the same environment variables and contains no committed credentials.

Staging and intermediate models are views; marts are tables by default. `fact_orders` and `fact_payments` are incremental `delete+insert` models keyed by their IDs. They reread rows at the maximum existing `updated_at` timestamp (`>=`) so timestamp ties are not dropped. The unique key makes replay idempotent. If source systems backdate updates older than the current maximum, run a full refresh or implement a suitable source lookback before relying on that model for such data.

Revenue is not summed after joining raw orders to raw order items and payments. `int_order_item_totals` first reduces item rows to one row per order; `int_order_details` then joins that aggregate to the order grain. Payments remain a separate payment-grain fact.

## Configure and run

Install optional dependencies and apply migrations from the project root:

```powershell
python -m pip install -r requirements-dbt.txt
python -m scripts.init_database
```

The dbt profile loads host, port, database, user, and password from the existing PostgreSQL environment (`POSTGRES_*`), with optional `DBT_*` overrides. Set real local credentials in the untracked `.env`; do not place secrets in `profiles.yml` or source control. The `spark_silver` schema is created by migration `005_spark_silver.sql`.

Parse the project graph without connecting to PostgreSQL:

```powershell
python -m processing.dbt.run_dbt parse
```

Check connectivity, compile models, execute models, then run tests:

```powershell
python -m processing.dbt.run_dbt debug
python -m processing.dbt.run_dbt compile
python -m processing.dbt.run_dbt run
python -m processing.dbt.run_dbt test
```

`compile`, `run`, and `test` may need database introspection and therefore require a reachable database with valid credentials and the Spark-published source tables. In particular, successful `parse` is not proof of database connectivity. The wrapper loads `.env`, sets isolated dbt project/profile paths, logs command output, and raises a nonzero failure rather than reporting a false success.

Run the dbt parser and runner failure-contract tests with the normal test suite:

```powershell
python -m pytest processing\tests\test_dbt_project.py -q
```

The database-backed dbt integration test is opt-in because it builds real warehouse relations. Enable it only after publishing all required Spark Silver sources and configuring a disposable/test database:

```powershell
$env:DBT_INTEGRATION_TESTS = "1"
python -m pytest processing\tests\test_dbt_project.py -q
Remove-Item Env:DBT_INTEGRATION_TESTS
```

Inspect the resulting relation counts and schemas with `psql` or a PostgreSQL client:

```sql
SELECT schemaname, tablename
FROM pg_tables
WHERE schemaname IN ('spark_silver', 'dbt_staging', 'dbt_intermediate', 'dbt_marts')
ORDER BY schemaname, tablename;

SELECT sales_date, order_count, gross_revenue
FROM dbt_marts.sales_summary
ORDER BY sales_date DESC
LIMIT 10;
```

## Airflow

The end-to-end DAG runs the Spark Silver task, validates Silver, runs dbt, executes dbt tests, and then validates the resulting marts. Airflow passes only small task metadata; dataset rows remain in Parquet/PostgreSQL. See [spark_dbt_architecture.md](spark_dbt_architecture.md) for the DAG sequence and Compose commands.
