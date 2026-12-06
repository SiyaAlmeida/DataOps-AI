# FastAPI Setup and Testing

## Configure a local administrator

From the project root in Windows PowerShell:

```powershell
Copy-Item .env.example .env
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
```

Generate a signing secret and password hash:

```powershell
$secret = python -c "import secrets; print(secrets.token_urlsafe(48))"
$secret
python -m backend.app.security
```

Enter and retain the generated password hash. Edit `.env` and set `API_SECRET_KEY` to the generated secret and `API_USERS_JSON` to a JSON object with the hash and role. Example format (replace the placeholder with the generated hash):

```dotenv
API_SECRET_KEY=<generated-random-secret>
API_USERS_JSON='{"admin":{"password_hash":"pbkdf2_sha256$600000$<salt>$<digest>","role":"admin"}}'
API_ACCESS_TOKEN_MINUTES=60
CORS_ORIGINS=http://localhost:5173,http://127.0.0.1:5173
AIRFLOW_API_URL=http://localhost:8080
AIRFLOW_API_USERNAME=
AIRFLOW_API_PASSWORD=
```

Never put plaintext passwords in `.env`, source control, or API responses. Create viewer accounts the same way, using `"role":"viewer"`. `API_SECRET_KEY` must have at least 32 characters. With no valid users and signing secret configured, login responds with 503; no default credential is enabled.

## Start the API

For persisted API endpoints, PostgreSQL and migrations are required:

```powershell
docker compose up -d postgres
python -m scripts.init_database
python -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000 --reload
```

The server process stays in the foreground. In a second PowerShell window:

```powershell
Invoke-RestMethod -Uri http://127.0.0.1:8000/health
Invoke-WebRequest -Uri http://127.0.0.1:8000/docs | Select-Object StatusCode
Invoke-WebRequest -Uri http://127.0.0.1:8000/openapi.json | Select-Object StatusCode
```

`/health` reports database connectivity separately; `degraded` means the API process is reachable but its configured PostgreSQL connection is not. Swagger is public and includes the bearer security scheme.

## Get a token and call the API

```powershell
$login = Invoke-RestMethod `
  -Method Post `
  -Uri http://127.0.0.1:8000/api/v1/auth/token `
  -ContentType "application/json" `
  -Body (@{ username = "admin"; password = "<your-password>" } | ConvertTo-Json)
$headers = @{ Authorization = "Bearer $($login.access_token)" }

Invoke-RestMethod -Uri http://127.0.0.1:8000/api/v1/overview -Headers $headers
Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/v1/pipelines?limit=20&offset=0" -Headers $headers
Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/v1/datasets/customers" -Headers $headers
Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/v1/ingestion/batches?status=failed" -Headers $headers
```

Use the **Authorize** button in Swagger, then paste the bearer token (without the `Bearer ` prefix). Admin-only examples:

```powershell
$body = @{ source = "postgres"; dataset = "orders"; mode = "incremental"; lookback_seconds = 0 } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/api/v1/ingestion/runs `
  -Headers $headers -ContentType "application/json" -Body $body

Invoke-RestMethod -Method Post `
  -Uri "http://127.0.0.1:8000/api/v1/quality/checks?dataset=orders&layer=source" `
  -Headers $headers
```

Airflow routes require the Airflow API URL and (when enabled) its API username/password. DAG triggering is allowlisted and requires admin role. CDC routes report broker/connector availability; starting Kafka and Debezium is optional and documented in [kafka_setup.md](kafka_setup.md). The API does not execute local Airflow DAGs or synthesize responses if a service is down.

## Test

The API unit tests use mocked SQL and external-service results; they do not require PostgreSQL, Airflow, Kafka, or Debezium:

```powershell
python -m pytest backend\tests -q
python -m pytest -q
python -m ruff check backend\app backend\tests
python -m ruff format --check backend\app backend\tests
```

The opt-in PostgreSQL, Airflow, Spark/dbt, and CDC end-to-end validations require their corresponding services. The tests in the default suite do not claim these external systems are available.
