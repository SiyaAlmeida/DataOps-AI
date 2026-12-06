# FastAPI Backend Architecture

## Runtime and structure

The Phase 9 API extends the existing application under `backend/app`. All new REST routes are under `/api/v1`; the existing `/`, `/health`, and Swagger `/docs` routes remain available. Endpoints are synchronous because the existing SQLAlchemy engine and platform integrations use synchronous drivers.

```text
backend/app/
  api/
    dependencies.py             Bearer identity and admin authorization
    v1/router.py                Versioned route composition
    v1/endpoints/                Auth, overview, pipelines, ingestion, datasets,
                                 quality, observability, issues, Airflow, CDC,
                                 lineage, and versioned health
  middleware/request_context.py Request ID propagation and structured request log
  schemas/common.py              Pagination, errors, auth and action request models
  services/airflow_service.py    Airflow REST client and DAG trigger allowlist
  services/query_service.py      Safe query pagination and secret redaction
  security.py                    JWT tokens and PBKDF2 password verification
  config.py                      Environment-backed settings
  database.py                    Existing SQLAlchemy engine and request connection
```

Routes query the existing `dataops`, `source`, `warehouse`, and CDC metadata schemas using SQLAlchemy bound parameters. Dataset table identifiers for source profiling come only from the fixed `ingestion.config.source_config.DATASETS` registry. Database writes use existing services, such as `QualityRepository.update_issue`; no duplicate orchestration engine or new application tables were added.

## Authentication and authorization

`POST /api/v1/auth/token` exchanges JSON username/password credentials for an HS256 JWT. Users are configured by `API_USERS_JSON`; it contains only PBKDF2-SHA256 password hashes and either `admin` or `viewer` role. Generate password hashes with `python -m backend.app.security`; plaintext passwords are not stored. Set a random `API_SECRET_KEY` of at least 32 characters. Tokens expire after `API_ACCESS_TOKEN_MINUTES`.

All versioned data APIs require a bearer token. Both roles can read. Admin is required to trigger ingestion/Airflow/quality jobs and change issue lifecycle state. Health and Swagger remain public. Invalid credentials, invalid tokens, and insufficient role return 401/403. An absent/invalid auth configuration disables login with a clear 503; there is no built-in default account.

The user registry is environment-backed for local/small deployment, not a multi-tenant identity store. No rate limiter is installed: an in-process limiter would be bypassed by multiple workers and is unsuitable for production; apply rate limits at an API gateway/reverse proxy before exposing the service publicly.

## Airflow, quality, and CDC integrations

- Pipeline and ingestion triggers call the existing Airflow REST API. Only known DAG identifiers are triggerable. Ingestion accepts a configured source, dataset, mode, and bounded lookback; it does not accept a filesystem path, SQL, shell command, or credentials.
- Quality execution delegates to `QualityEngine`, `load_related_records`, and `QualityRepository`. Results are persisted in the existing quality tables.
- Airflow run/task history reads application-level task executions from `dataops.airflow_task_executions`; Airflow REST is used for DAG listings, current DAG runs, status, and triggers.
- CDC status reads `dataops.cdc_*` metadata and uses existing Kafka/Debezium health helpers. A service that is offline is reported as unavailable; no synthetic counts are substituted.
- Lineage is built from recorded ingestion batches and transformation runs. A graph edge is included only when corresponding lineage records exist.

`AIRFLOW_API_URL`, `AIRFLOW_API_USERNAME`, and `AIRFLOW_API_PASSWORD` configure Airflow. Do not return or log these credentials. Database errors are returned as a generic 503, validation errors are sanitized, and unexpected errors include a request identifier without exposing traceback detail to the client.

## Request context, CORS, and API docs

`X-Request-ID` is accepted only when it matches a bounded safe character pattern; otherwise a UUID is generated. The value is added to the response and structured request log. CORS origins come from `CORS_ORIGINS` and default to the two local Vite development origins. OpenAPI/Swagger is at `/docs`; bearer authentication is represented by an HTTP Bearer security scheme.

## Run and test

See [api_setup.md](api_setup.md) for PowerShell setup, hash generation, token acquisition, live API calls, and tests. The API can start without Kafka/Airflow; the database is required for persisted dataset operations. Unit tests override SQL and external clients so they do not require those services.
