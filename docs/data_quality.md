# Data Quality Engine

## Design and execution

Phase 7 adds one custom, rule-driven validation engine in `data_quality/`. It complements rather than replaces the current controls:

- Ingestion continues to validate/cast source records and quarantine record-level input errors.
- The Spark Bronze-to-Silver job remains the distributed validator for large Parquet batches. The Airflow quality stage records its rejection count from `dataops.transformation_runs`; it does not rerun Spark's expensive validations.
- dbt remains authoritative for warehouse SQL tests. The Airflow adapter parses dbt's `run_results.json` and persists the outcomes without running tests a second time.
- The reusable Python engine validates source, Bronze, Silver, and supported Gold data; all quality check runs and observations are stored in PostgreSQL.

Great Expectations was not added. The project already has ingestion contracts, Spark validations, and dbt tests; a second expectation framework would overlap those systems and add a separate dependency/compatibility surface. The custom engine uses YAML rules and small focused Python rule executors while Spark/dbt retain their existing high-volume and warehouse-specific checks.

Rules return `passed`, `warning`, `failed`, or `error`, along with severity (`critical`, `high`, `medium`, `low`), records evaluated/passed/failed, failure percentage, thresholds, metrics, and bounded failure samples. A record's email/phone value is deliberately not copied into issue samples. A failed rule is persisted before Airflow applies a blocking-severity gate. By default only critical failures block; change `QUALITY_BLOCKING_SEVERITIES` to add severities such as `high`.

## Rule families

- **Completeness:** configured required fields and per-column missing percentages.
- **Uniqueness:** primary and configured business keys.
- **Validity:** email/phone shape, nonnegative/positive values, enumerated statuses, and timestamp ordering.
- **Consistency:** foreign keys and cross-dataset timestamp relationships.
- **Business rules:** order total component reconciliation; order subtotal vs. item line totals; line total vs. quantity and unit price; payment timestamp requirements; inventory reserved/on-hand bounds; and return quantity/refund against the related order item.

Money and inventory rules follow the actual SQL schema and [`EcommerceDataGenerator`](../ingestion/generators/ecommerce.py): orders use 8% tax rounded to cents, shipping is free at subtotal `$100.00` and otherwise `$7.99`, order subtotal is the sum of line totals, line total is unit price times quantity, and returns cannot exceed the item quantity and use unit price times return quantity. No rule equates the sum of payment attempts to order revenue, because the schema permits multiple payment rows and does not define settlement semantics.

Configure rules in [`rules.yml`](../data_quality/configurations/rules.yml) or set `QUALITY_RULES_FILE` to an alternate YAML file. Each rule has an ID, name, type, severity, optional dataset layers, and thresholds. Failure percentage greater than the failure threshold is `failed`; greater than the warning threshold is `warning`; otherwise it passes. Thresholds for volume/freshness are described in [data_observability.md](data_observability.md).

## PostgreSQL history and issue lifecycle

Migration `006_data_quality_observability.sql` creates:

- `dataops.quality_rules`: the active rule definitions.
- `dataops.quality_check_runs`: one execution summary per dataset and layer, including batch and Airflow run reference.
- `dataops.quality_check_results`: per-rule measurements and samples.
- `dataops.quality_issues`: actionable issues with severity, lifecycle, timestamps, occurrence count, and notes.
- `dataops.dataset_observations`: historical numeric and schema metrics.
- `dataops.dataset_schema_snapshots`: canonical schema definitions and fingerprints.

Issue fingerprints use `(dataset, layer, rule)` so recurring failures update one open/acknowledged issue and increment its occurrence count. Resolving/ignoring it closes that active issue; a later recurrence creates a new issue. Update issue status from PowerShell:

```powershell
python -m data_quality.manage_issues <ISSUE_UUID> --status acknowledged --notes "Investigating upstream change"
python -m data_quality.manage_issues <ISSUE_UUID> --status resolved --notes "Source data corrected"
```

Quality findings do not remove or rewrite source records. Existing Bronze, Silver rejected Parquet, and `dataops.rejected_records` remain the quarantine mechanisms.

## Run a check

From the project root, configure `.env`, install the application dependencies, start PostgreSQL, and apply migrations:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
docker compose up -d postgres
python -m scripts.init_database
```

Run against the source tables, one committed Bronze batch, all Silver batches (or a specific batch), or the implemented dbt Gold models:

```powershell
python -m data_quality.run --dataset orders --layer source
python -m data_quality.run --dataset orders --layer bronze --batch-id <INGESTION_BATCH_UUID>
python -m data_quality.run --dataset orders --layer silver --batch-id <INGESTION_BATCH_UUID>
python -m data_quality.run --dataset orders --layer gold
```

Source/Silver related tables are loaded from the same layer for relationship and reconciliation checks. Gold mappings are currently provided for `customers`, `products`, `orders`, and `payments`, matching the dbt models; unsupported Gold datasets fail explicitly instead of pretending to have been checked.

Inspect persisted outcomes:

```sql
SELECT dataset_name, layer, status, records_evaluated, records_failed,
       started_at, pipeline_execution_ref
FROM dataops.quality_check_runs
ORDER BY started_at DESC
LIMIT 25;

SELECT q.dataset_name, q.layer, r.rule_key, r.severity, r.status,
       r.records_evaluated, r.records_failed, r.failure_percentage
FROM dataops.quality_check_results r
JOIN dataops.quality_check_runs q ON q.id = r.check_run_id
ORDER BY r.executed_at DESC
LIMIT 50;

SELECT dataset_name, layer, rule_key, severity, status, occurrence_count,
       first_seen_at, last_seen_at, issue_detail
FROM dataops.quality_issues
WHERE status IN ('open', 'acknowledged')
ORDER BY severity, last_seen_at DESC;
```

## Airflow and tests

The full DAG checks quality after Bronze validation, Silver transformation, and dbt tests. It can be disabled for one run with DAG configuration `"quality_enabled": false`. `QUALITY_BLOCKING_SEVERITIES` controls whether critical/high failures stop the DAG; nonblocking failures and warnings remain persisted. Airflow carries only summary fields and issue rule IDs in XCom.

```powershell
python -m pytest data_quality\tests orchestration\tests -q
python -m pytest processing\tests ingestion\tests backend\tests -q
```

The PostgreSQL persistence, recurring-issue, and resolution lifecycle integration test is opt-in because it applies migrations and writes to the configured database. It creates uniquely named fixture rows and removes them afterward:

```powershell
$env:QUALITY_INTEGRATION_TESTS = "1"
python -m pytest data_quality\tests\test_quality_postgres.py -q
Remove-Item Env:QUALITY_INTEGRATION_TESTS
```

Actual PostgreSQL persistence is required to verify the database integration; the normal unit tests use controlled in-memory test doubles.
