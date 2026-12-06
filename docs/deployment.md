# Testing, CI, Docker, and Deployment

This guide covers the default local development stack and the optional Compose
profiles. The repository's default Compose stack includes PostgreSQL, FastAPI,
and the React dashboard. MinIO, Airflow, and Kafka/Debezium remain optional.
Starting a service is not evidence that an end-to-end integration has passed;
use the checks below and review service health before making that claim.

## Prerequisites

- Python 3.12+
- Node.js 20+ and npm
- Docker Desktop with Docker Compose v2 for container deployment
- For optional profiles, sufficient memory and the required Linux container
  support; Spark/dbt and CDC workloads can be resource-intensive.

## Environment configuration

From the project root, create a local environment file:

```powershell
Copy-Item .env.example .env
```

Set a non-default PostgreSQL password, `API_SECRET_KEY`, and `API_USERS_JSON`
before exposing the app beyond a local development machine. Generate an API
signing secret and a PBKDF2 password hash with:

```powershell
python -c "import secrets; print(secrets.token_urlsafe(48))"
python -m backend.app.security
```

Put the generated hash (not a plaintext password) and an `admin` or `viewer`
role in `API_USERS_JSON`. Keep `.env` private and out of source control.

| Variables | Purpose |
|---|---|
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | Application database; Compose sets the API container's host to `postgres`. |
| `API_SECRET_KEY`, `API_USERS_JSON`, `API_ACCESS_TOKEN_MINUTES` | JWT signing, configured accounts/roles, and token lifetime. |
| `BACKEND_PORT`, `FRONTEND_PORT`, `CORS_ORIGINS` | Published ports and permitted browser origins. |
| `VITE_API_BASE_URL` | Local Vite API origin; set it in the process environment or `frontend/.env.local` because Vite does not auto-load the root `.env`. Docker uses a same-origin `/api/` reverse proxy instead. |
| `MEDALLION_STORAGE_BACKEND`, `MEDALLION_LOCAL_ROOT`, `MINIO_*` | Local/MinIO object storage settings. MinIO uses the `storage` profile. |
| `AIRFLOW_*` | Airflow metadata database, credentials, schedules, and health thresholds; Airflow uses the `airflow` profile. |
| `SPARK_*`, `DBT_*` | Spark resource settings and dbt timeouts/logging. |
| `QUALITY_*`, `OBS_*` | Quality thresholds, optional notification integrations, and pipeline-monitoring thresholds. |
| `KAFKA_*`, `CDC_*`, `DEBEZIUM_CONNECT_*` | Kafka, Debezium, CDC consumer, topic, and health settings; CDC uses the `cdc` profile. |
| `INGEST_*` | Optional external source connection, file directory, and REST API settings. |

`.env.example` lists the complete supported configuration template. Values in
that template are local development placeholders, not production credentials.

## Run locally without Docker

Start PostgreSQL separately and configure its connection in `.env`, then from
the project root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r backend\requirements.txt -r requirements-dev.txt -r requirements-streaming.txt
python -m scripts.init_database
python -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000
```

In another PowerShell window:

```powershell
Set-Location frontend
npm ci
npm run dev
```

Open `http://127.0.0.1:5173`; API docs are at
`http://127.0.0.1:8000/docs`. For a live data demonstration, seed the source
database using the generation commands in the Phase 2 section of the root
README, then run ingestion and the processing workflow described there.

## Run with Docker Compose

After preparing `.env` and setting local credentials:

```powershell
docker compose up --build -d
docker compose ps
Invoke-RestMethod -Uri http://127.0.0.1:8000/health
Invoke-WebRequest -Uri http://127.0.0.1:5173/health | Select-Object StatusCode
```

The API waits for PostgreSQL health, applies the versioned SQL migrations, then
starts Uvicorn. The dashboard is served by Nginx; `/api/` and `/health` are
proxied to the API over the Compose network. Browse to
`http://127.0.0.1:5173` and sign in with the account configured in `.env`.
`/health` is an API liveness check; inspect its `database.status` field too.

Optional profiles (each command also starts the default PostgreSQL/API/UI
services):

```powershell
docker compose --profile storage up --build -d
docker compose --profile airflow up --build -d
docker compose --profile cdc up --build -d
docker compose --profile storage --profile airflow --profile cdc up --build -d
```

Inspect startup and health details with:

```powershell
docker compose ps
docker compose logs --tail 100 postgres api frontend
docker compose --profile airflow logs --tail 100 airflow-init airflow-webserver airflow-scheduler
docker compose --profile cdc logs --tail 100 kafka debezium cdc-bootstrap cdc-consumer
```

Stop containers without deleting the persistent database/object-store volumes:

```powershell
docker compose down
```

## Tests and quality checks

From the project root, install the dependencies used by the normal test suite:

```powershell
python -m pip install -r backend\requirements.txt -r requirements-dev.txt -r requirements-streaming.txt
python -m pytest -q
python -m ruff check backend\app backend\tests data_quality ingestion orchestration processing scripts storage streaming
```

The default test suite uses isolated fixtures and fakes for database/external
service contracts; it does not prove that PostgreSQL, Airflow, Spark/dbt,
Kafka/Debezium, or MinIO is running. The PostgreSQL quality persistence
integration test is opt-in:

```powershell
$env:QUALITY_INTEGRATION_TESTS = "1"
python -m pytest data_quality\tests\test_quality_postgres.py -q
```

dbt's database build/test integration is separately opt-in with
`DBT_INTEGRATION_TESTS=1` and configured PostgreSQL/Spark Silver sources.

Build the frontend from its directory:

```powershell
Set-Location frontend
npm ci
npm run build
```

There is currently no frontend test runner or frontend test script; CI runs a
test command only if one is later configured, and always runs the production
build. Dashboard navigation and loading/error behavior should be checked in a
browser with the API available.

## GitHub Actions

- `Backend CI` installs the backend/test/streaming dependency sets, runs the
  full Pytest suite, then Ruff on the application and test packages.
- `Frontend CI` runs `npm ci`, an optional configured test script, and
  `npm run build`.
- Both workflows run on pull requests, manual dispatch, and relevant pushes.
  External-service integration tests remain opt-in and are not represented as
  passing merely because unit tests pass.

## Troubleshooting

- **API health is `degraded` / database-backed views return 503:** verify
  PostgreSQL health, `.env` database values, and `docker compose logs postgres
  api`; in containers the API must connect to host `postgres`, not `localhost`.
- **Login returns 503 or rejects the account:** configure a sufficiently long
  `API_SECRET_KEY` and a valid PBKDF2 hash/role in `API_USERS_JSON`; restart
  `api` after changing environment values.
- **Dashboard cannot reach API:** when using Compose, open the UI on its
  published port so its same-origin `/api/` requests pass through Nginx. For
  local Vite, ensure `VITE_API_BASE_URL` points to the host API and the
  corresponding origin is included in `CORS_ORIGINS`.
- **Port is already allocated:** change `POSTGRES_PORT`, `BACKEND_PORT`,
  `FRONTEND_PORT`, or the optional service's documented port in `.env`, then
  retry.
- **Optional service profile fails to initialize:** inspect its init and
  dependent service logs; check credentials, memory, image architecture, and
  health before retrying. Do not treat Compose configuration parsing as a
  successful service integration test.
- **Spark/dbt or CDC behavior is unavailable:** confirm its profile and
  prerequisites, then execute the subsystem-specific verification steps in
  `docs/spark.md`, `docs/dbt.md`, `docs/kafka_setup.md`, and
  `docs/cdc_operations.md`.

## Verification boundaries

Report actual outcomes separately: unit tests, static checks, health endpoints,
and live pipeline execution are distinct evidence. Database-backed dashboard
metrics, a full source-to-Gold run, Airflow scheduling, Spark/dbt execution,
MinIO writes, and Debezium CDC require live services and representative source
records. The local CI and test suite do not synthesize those results.
