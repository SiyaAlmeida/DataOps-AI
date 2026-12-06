# Interview Preparation: DataOps AI

These summaries are grounded in the current repository. Do not claim that
optional services are live or that performance improved unless you have
measured it yourself.

## 30-second explanation

“DataOps AI is an e-commerce data engineering platform that demonstrates
multi-source batch ingestion, incremental watermarks, raw Parquet retention,
Bronze-to-Silver Spark processing, dbt marts, and Airflow orchestration. It
records pipeline metadata, quality results, issues, freshness/volume/schema
observations, and optional PostgreSQL CDC through Debezium and Kafka. A FastAPI
backend exposes those records to a React monitoring dashboard. The components
are implemented in the repository, while several integrations still require
local services and end-to-end verification.”

## Two-minute explanation

“The source domain contains customers, products, orders, items, payments,
inventory, shipments, and returns. Ingestion uses adapters for PostgreSQL, CSV,
JSON, and REST. A common runner validates/coerces records, stores row failures
as rejections, upserts accepted rows into PostgreSQL, and tracks batches,
watermarks, and counts. Its incremental cursor is composite so records with
the same timestamp can still be ordered; a failed or partial batch does not
advance that cursor.

Raw rows can be stored in immutable batch-scoped Parquet under Bronze, using
local storage or MinIO. The scheduled Airflow DAG coordinates source checks,
ingestion, Bronze checks, Spark Silver processing, dbt models/tests, Gold
quality checks, and task telemetry. Spark writes Silver Parquet and a typed
`spark_silver` snapshot. dbt builds staging, intermediate, and mart schemas.
There is also a separate Python Silver/Gold path.

Quality rules are configured in YAML. Check results, issue records, freshness,
volume, schema, and task observations are persisted in PostgreSQL metadata.
Optional CDC captures logical PostgreSQL changes with Debezium/Kafka and uses a
durable receipt/current-state overlay with at-least-once semantics. FastAPI
provides authenticated endpoints; the React app presents monitoring pages.
During the last local check, login worked, but PostgreSQL was disconnected, so
database-backed data was not verified live.”

## Five-minute technical walk-through

1. **Model and config:** `infrastructure/postgres/001_initial_schema.sql`
   defines business entities and keys. `ingestion/config/source_config.py`
   describes datasets, fields, primary keys, and watermark metadata.
2. **Ingestion:** `ingestion/run.py` selects a source adapter and
   `IngestionRunner.run` in `ingestion/loaders/base_loader.py` coordinates
   extraction, validation, optional Bronze writes, idempotent upserts,
   rejection capture, and batch finalization.
3. **Incremental safety:** `WatermarkManager` stores a per-dataset composite
   cursor. PostgreSQL extraction sorts by timestamp plus tie-breaker. Cursor
   advancement is conditional on the run having no extraction failure or
   rejects. Upserts skip unchanged rows and reject conflicting duplicate keys.
4. **Storage/transforms:** `storage/object_store.py` writes Snappy-compressed
   Parquet in local or MinIO mode. Bronze objects use date/batch partitions and
   immutable writes. Spark processes Bronze batches to Silver, writes
   rejected-record outputs, records transformation lineage, and publishes a
   typed snapshot to `spark_silver`.
5. **Analytics/orchestration:** dbt reads five Spark snapshot sources and
   builds 15 models (5 staging, 3 intermediate, 7 marts). Seven Airflow DAGs
   include the full pipeline, ingestion, layer-specific jobs, and health/CDC
   monitoring. Task attempts are recorded in `dataops`.
6. **Quality/operations:** `QualityEngine` runs YAML rules. Dataset-layer
   checks store results, observations, schema snapshots, and issues. Pipeline
   health uses the `pipeline` layer and persists observations without a dataset
   schema snapshot. Airflow can block on configured severities after persisting
   the result.
7. **CDC:** Debezium sends PostgreSQL logical changes to Kafka. The consumer
   parses and validates an event, writes CDC Bronze and an event receipt/current
   state in PostgreSQL, then commits the Kafka next offset. Kafka and SQL are
   not a shared transaction, so this is not exactly-once. A poison event can
   block its partition because transient retries are uncapped.
8. **Serving:** FastAPI routes query these real records. HS256 JWTs use PBKDF2
   password hashes and viewer/admin roles. React calls these APIs using a
   centralized bearer client. The token currently lives in `sessionStorage`;
   a production design should use secure HttpOnly cookies and CSRF controls.

## Design choices to explain

- **Batch cursor + tie-breaker:** deterministic paging when timestamps repeat.
- **Separate source and metadata schemas:** business records are distinct from
  operational execution history.
- **Immutable Bronze:** preserve what arrived and make retry behavior
  inspectable; rebuild derived Silver/Gold outputs rather than rewriting raw
  data.
- **Python and Spark paths:** reusable Python transformations are preserved;
  Spark/dbt provide the separate distributed/SQL pipeline path.
- **dbt marts over Spark snapshots:** SQL models use typed current-state
  snapshots rather than depending on Parquet readers in every SQL model.
- **Airflow adapters:** orchestration calls project logic and tracks attempts;
  it does not duplicate transformation rules.
- **Persist before blocking:** quality results remain available even if a
  configured severity causes the DAG task to fail.
- **At-least-once CDC:** receipt keys and current-state guards make replays
  manageable, but Kafka and PostgreSQL cannot commit atomically together here.

## 45 implementation-based questions and answers

### Architecture and modeling

1. **What problem does the project solve?**\
   It demonstrates ingestion, transformation, monitoring, and issue visibility
   for an e-commerce data platform; it is not just one transformation script.

2. **What are the eight source entities?**\
   Customers, products, orders, order items, payments, inventory, shipments,
   and returns.

3. **What is stored in `source`, `dataops`, and analytics schemas?**\
   `source` holds business records; `dataops` holds run/quality/observability
   metadata; analytics schemas hold Spark snapshots, dbt models, and legacy
   warehouse outputs.

4. **What are the key source relationships?**\
   Orders reference customers; items reference orders/products; payments and
   shipments reference orders; returns reference order items.

5. **Why does fact grain matter?**\
   A join from one order row to many item rows duplicates order-level measures.
   Aggregate to a consistent grain before summing.

6. **Is Gold a single implementation?**\
   No. A Python Gold publisher targets legacy `warehouse.*`; the full Airflow
   DAG runs Spark then dbt marts.

### Ingestion and storage

7. **What sources are supported by the batch path?**\
   PostgreSQL, CSV, JSON, and REST/API source adapters.

8. **What is the runner's role?**\
   It coordinates source extraction, validation, Bronze writing when supplied,
   upsert, rejection persistence, and run/batch metadata.

9. **How is an incremental cursor represented?**\
   As a composite watermark value and tie-breaker, normally timestamp plus a
   configured key.

10. **When does the watermark advance?**\
    Only when extraction succeeds and no records are rejected; failed and
    partial batches leave the previous cursor.

11. **How are duplicate keys treated?**\
    Identical duplicate records in a batch are skipped; conflicting payloads
    for one key are rejected.

12. **What is the difference between `partial` and `failed`?**\
    Row-level rejects can result in `partial`; extraction-level errors result
    in `failed`.

13. **Does a retry of partial ingestion retry only rejected rows?**\
    Not necessarily. The Airflow adapter can return the prior partial result
    for a stable batch/run identity rather than replaying only rejects.

14. **Where is raw Bronze data stored?**\
    As Parquet objects in the local filesystem or configured MinIO bucket, not
    in a SQL Bronze table.

15. **How are Bronze paths partitioned?**\
    By layer, dataset, ingestion date, batch ID, and part number.

16. **Can the object-store helper delete Bronze?**\
    No. Its deletion helpers reject Bronze; derived Silver/Gold batch outputs
    can be removed for rebuilding.

### Orchestration and transforms

17. **What does Airflow do?**\
    It sequences existing ingestion, Spark, dbt, validation, and monitor
    operations and records task attempts.

18. **How many DAGs are defined?**\
    Seven: full pipeline, source ingestion, Bronze ingestion, Bronze-to-Silver,
    Silver-to-Gold, pipeline health, and CDC health.

19. **What is the default full-pipeline schedule?**\
    `0 2 * * *`, subject to configuration and runtime availability.

20. **How do Spark and dbt connect?**\
    Spark publishes a typed current-state PostgreSQL snapshot; dbt declares
    those `spark_silver` tables as sources.

21. **What does Spark write?**\
    Silver Parquet, rejected-record output, transformation lineage, and a
    current-state `spark_silver` snapshot.

22. **How many dbt models are present?**\
    Fifteen: five staging, three intermediate, seven marts.

23. **Does the dbt quality integration rerun tests?**\
    It collects existing dbt test results instead of rerunning dbt tests.

24. **What is a full Spark rebuild for?**\
    It allows derived output to be recomputed rather than skipping previously
    recorded batches.

### Quality and observability

25. **Where are rules configured?**\
    In `data_quality/configurations/rules.yml`.

26. **What does `QualityEngine.run` do?**\
    Selects enabled rules for a dataset/layer, evaluates them, adds applicable
    rejection checks, invokes observation logic, and persists the outcome.

27. **How does a failed rule become an issue?**\
    `QualityRepository.persist_run` stores results and `_upsert_issue` uses a
    stable dataset/layer/rule fingerprint to create/update the issue and
    occurrence count.

28. **Does a blocking quality failure erase its result?**\
    No. The Airflow integration applies the blocking decision after persistence.

29. **What kinds of observability records exist?**\
    Freshness, volume/change, schema snapshots, and pipeline task-health
    information.

30. **How does pipeline-monitor persistence differ from dataset quality runs?**\
    Pipeline health records use the `pipeline` layer. Their transaction persists
    the run and observations but skips schema snapshots, which apply only to
    source and medallion data layers. A regression test covers this behavior.

31. **Does CDC automatically run the general quality rules?**\
    No. CDC processing is separate, and the quality source reader does not
    directly read CDC's `cdc_<dataset>` Bronze/current-state path.

### CDC

32. **How does Debezium read PostgreSQL changes?**\
    Through logical replication configured with `pgoutput` and a persistent
    slot/publication.

33. **What event operations are mapped?**\
    Create, update, delete, snapshot-read (`c`, `u`, `d`, `r`), with null
    tombstone messages represented separately.

34. **When does the consumer commit the Kafka offset?**\
    After event processing succeeds; it commits `message.offset + 1`.

35. **Why is the CDC guarantee not exactly once?**\
    Kafka offset commit and PostgreSQL transaction are not atomic together.
    Durable receipt keys and state guards help make replay safe.

36. **What happens when an event repeatedly fails?**\
    The consumer seeks to it and retries; there is no maximum retry count, so
    later messages in the same partition can be blocked.

37. **What is the DLQ for?**\
    Malformed/rejected CDC events; it is separate from uncapped transient
    processing retries.

### API, UI, and delivery

38. **How are API responses paginated?**\
    Commonly `{items,total,limit,offset}`.

39. **How is authentication implemented?**\
    PBKDF2-SHA256 password hashes and HS256 JWT bearer tokens, with viewer/admin
    roles.

40. **Where does the UI store its access token?**\
    `sessionStorage`; it is accessible to JavaScript and is not equivalent to
    an HttpOnly cookie.

41. **What happens when the backend DB is unavailable?**\
    Database-backed API queries return sanitized errors/503 and the UI presents
    error states rather than fabricated KPIs.

42. **Which dashboard APIs are not fully surfaced?**\
    Ingestion/quality triggers, Airflow health, CDC health, schema history,
    general observation history, and transformation history are examples.

43. **Does Docker Compose start API and frontend?**\
    No. It defines infrastructure service profiles; start Uvicorn and Vite
    separately.

44. **Are frontend flows tested?**\
    No frontend tests or test script were found. A Vite build verifies
    TypeScript compilation and bundling, not user workflows.

45. **What evidence supports the current test claims?**\
    The backend test command completed with 16 passing tests and the frontend
    production build completed successfully. Full-stack live integrations were
    not proven by those checks.

## Honest limitations to discuss

- The pipeline health persistence mismatch needs a targeted correction and
  regression test.
- CDC retry handling needs a bounded policy or operationally controlled poison
  message strategy.
- The frontend should gate every admin action and test route/API/error behavior.
- Token handling should move to a server-managed secure cookie before public
  deployment.
- Live integration claims require a working PostgreSQL and optional Airflow,
  Spark/dbt, MinIO, Kafka, and Debezium stack.
