# Frontend Setup

The React app is served by Vite during local development and by Nginx in the
Docker Compose stack. Local Vite requests the API directly; the Compose UI
routes API requests through Nginx to the `api` service on the internal
Compose network.

## Local PowerShell setup

Configure `.env` at the repository root, start PostgreSQL, and run these
commands from the project root:

```powershell
Copy-Item .env.example .env
python -m pip install -r backend\requirements.txt -r requirements-dev.txt
docker compose up -d postgres
python -m scripts.init_database
python -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000 --reload
```

In another PowerShell window:

```powershell
Set-Location C:\Users\siyal\Desktop\DataOps-AI\frontend
npm ci
$env:VITE_API_BASE_URL = "http://127.0.0.1:8000"
npm run dev
```

Open `http://127.0.0.1:5173`. API documentation is at
`http://127.0.0.1:8000/docs`. Vite is launched with `frontend` as its project
root, so it does not automatically load the repository-root `.env`; provide
`VITE_API_BASE_URL` as a process variable or in `frontend/.env.local`.

## Docker Compose

See [deployment.md](./deployment.md#run-with-docker-compose) for the complete
default-stack startup and optional profile commands. In Compose, open the UI
on its published frontend port; its `/api/` requests are proxied to FastAPI.

## Build and tests

From `frontend`:

```powershell
npm ci
npm run build
```

There is no frontend test runner or frontend test script in the current
package. Dashboard routes and API-backed loading/error behavior can be checked
in a browser; live data requires a connected database and actual pipeline
records.

Run Python tests and linting from the repository root:

```powershell
python -m pytest -q
python -m ruff check backend\app backend\tests data_quality ingestion orchestration processing scripts storage streaming
```

## Troubleshooting

- If PostgreSQL is unavailable, the API reports a degraded health status and
  database-backed pages show the API error response.
- Configure `API_SECRET_KEY` and PBKDF2-hashed users in `.env` before logging
  in; see [api_setup.md](./api_setup.md).
- For local Vite, ensure `VITE_API_BASE_URL` points to the host API and that
  the Vite origin is included in `CORS_ORIGINS`.
- In Compose, do not set the browser's API URL to the container DNS name; the
  browser uses the UI's same-origin `/api/` proxy.
- Docker, Airflow, Kafka, Debezium, and MinIO runtime integration must be
  verified on a machine where those services are available.
