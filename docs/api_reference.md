# DataOps AI API Reference

Base prefix: `http://localhost:8000/api/v1`. Except for versioned health and authentication, endpoints require `Authorization: Bearer <JWT>`. Viewer and admin roles may read; mutating operations require admin.

Paginated endpoints accept `limit` (default 50, maximum 200 unless documented otherwise) and `offset` (default 0). Standard page response:

```json
{"items": [], "total": 0, "limit": 50, "offset": 0}
```

Errors use a stable envelope with a request ID:

```json
{"error":{"code":"validation_error","message":"Request validation failed.","request_id":"...","details":[]}}
```

## Health and authentication

| Method | Path | Access | Purpose |
|---|---|---|---|
| GET | `/health` | Public | Existing application and database health |
| GET | `/api/v1/health` | Public | Versioned health |
| POST | `/auth/token` | Public | JSON username/password to bearer JWT |
| GET | `/auth/me` | Bearer | Current username and role |
| GET | `/docs` | Public | Swagger UI |

Token request:

```json
{"username":"admin","password":"<configured password>"}
```

Token response includes `access_token`, `token_type`, `expires_in`, and `role`.

## Overview and pipelines

| Method | Path | Purpose |
|---|---|---|
| GET | `/overview` | Counts and rates computed from current database records |
| GET | `/pipelines` | Paginated pipeline definitions |
| GET | `/pipelines/{pipeline_id}` | Pipeline detail |
| GET | `/pipelines/{pipeline_id}/runs` | Run history, optional `status` |
| GET | `/pipelines/runs/{run_id}` | Pipeline run details |
| GET | `/pipelines/runs/{run_id}/tasks` | Recorded task attempts when linked to an Airflow run |
| GET | `/pipelines/errors` | Recent failed application pipeline runs |
| POST | `/pipelines/{pipeline_id}/trigger` | Admin trigger using configured `airflow_dag_id`; optional dataset |

The overview includes dataset/pipeline/run counts, success rate, actual ingestion and transformation counts, quality run counts, open issues, active persisted CDC connectors, and last successful application pipeline execution. An empty database returns zero counts, not dashboard placeholders.

## Ingestion and datasets

| Method | Path | Purpose |
|---|---|---|
| GET | `/ingestion/sources` | Configured sources; connection secrets are redacted |
| GET | `/ingestion/sources/{source_id}` | Source detail with redaction |
| POST | `/ingestion/runs` | Admin request to trigger allowlisted `source_ingestion` DAG |
| GET | `/ingestion/batches` | Paginated history; optional `dataset`, `status` |
| GET | `/ingestion/batches/{batch_id}` | Batch statistics and watermarks |
| GET | `/ingestion/rejected-records` | Rejected records; optional `batch_id`, `dataset` |
| GET | `/ingestion/watermarks` | Watermark values; optional `dataset` |
| GET | `/datasets` | Dataset metadata; optional `source_id` |
| GET | `/datasets/{dataset_name}` | Configured schema, columns, key, and actual table row count |
| GET | `/datasets/{dataset_name}/statistics` | Actual record count and latest `updated_at` |

Ingestion trigger request:

```json
{"source":"postgres","dataset":"orders","mode":"incremental","lookback_seconds":0}
```

Allowed source values: `postgres`, `csv`, `json`, `api`. The actual source path, API URL, or credentials are read from existing environment configuration, never supplied by this API.

## Quality and observability

| Method | Path | Purpose |
|---|---|---|
| GET | `/quality/rules` | YAML-configured rules; optional `dataset` |
| GET | `/quality/rules/{rule_key}` | One rule detail |
| POST | `/quality/checks?dataset=orders&layer=source` | Admin on-demand engine check; Bronze/Silver require `batch_id` |
| GET | `/quality/checks` | Run history filtered by dataset, layer, status, severity, `since`, `until` |
| GET | `/quality/checks/{run_id}` | Run with persisted per-rule results |
| GET | `/quality/statistics` | Persisted pass/fail/warning counts |
| GET | `/observability/observations` | Historical metrics; filters dataset/layer/metric/time |
| GET | `/observability/freshness` | Latest freshness age/status by dataset/layer |
| GET | `/observability/volumes` | Volume and volume-change records |
| GET | `/observability/schemas/{dataset}` | Schema snapshots, optional layer |
| GET | `/observability/pipeline-trends` | Recorded task durations/status/retries/errors |

Quality check execution requires an administrator and uses the existing quality engine/storage readers. It may read a full dataset for a source-layer check; use with care on large datasets.

## Issues

| Method | Path | Purpose |
|---|---|---|
| GET | `/issues` | Paginated issues filtered by `status`, `severity`, `dataset` |
| GET | `/issues/{issue_id}` | Issue detail |
| PATCH | `/issues/{issue_id}` | Admin acknowledge, resolve, ignore, reopen |

PATCH body:

```json
{"status":"acknowledged","notes":"Assigned to the data engineering team."}
```

Status transitions are validated and issue updates are persisted through the existing quality repository.

## Airflow

| Method | Path | Purpose |
|---|---|---|
| GET | `/airflow/health` | Airflow REST API health |
| GET | `/airflow/dags` | DAG list, pagination |
| GET | `/airflow/dags/{dag_id}` | Allowlisted DAG details |
| GET | `/airflow/dags/{dag_id}/runs` | DAG run history |
| GET | `/airflow/dags/{dag_id}/runs/{run_id}/tasks` | Task instances |
| POST | `/airflow/dags/{dag_id}/runs` | Admin trigger; DAG ID is allowlisted |

Trigger accepts the ingestion request body only for `source_ingestion`. Other DAGs receive an empty configuration. Airflow unavailability returns HTTP 503; no local substitute execution is attempted.

## CDC and lineage

| Method | Path | Purpose |
|---|---|---|
| GET | `/cdc/connectors` | Persisted connector health |
| GET | `/cdc/consumer` | Latest persisted consumer heartbeat and counts |
| GET | `/cdc/events` | Paginated event receipts; filter `dataset`, `status` |
| GET | `/cdc/topics` | Kafka topic availability; explicit unavailable status if broker is down |
| GET | `/cdc/health` | Existing connector/broker/consumer/lag check and observability persistence |
| GET | `/lineage?dataset=orders` | Structured nodes/edges from recorded batches and transformations |
| GET | `/lineage/transformations` | Transformation history; optional dataset |

CDC health checking contacts external services and writes its observations; it may return 503 when the integration cannot be evaluated. Lineage includes only edges supported by stored execution records.
