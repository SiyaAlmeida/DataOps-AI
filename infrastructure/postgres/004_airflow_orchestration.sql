CREATE TABLE IF NOT EXISTS dataops.airflow_task_executions (
    id UUID PRIMARY KEY,
    dag_id VARCHAR(250) NOT NULL,
    dag_run_id VARCHAR(250) NOT NULL,
    task_id VARCHAR(250) NOT NULL,
    try_number INTEGER NOT NULL CHECK (try_number > 0),
    dataset_name VARCHAR(160),
    batch_id UUID REFERENCES dataops.ingestion_batches(id) ON DELETE SET NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    duration_seconds DOUBLE PRECISION,
    status VARCHAR(16) NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    records_processed BIGINT NOT NULL DEFAULT 0 CHECK (records_processed >= 0),
    error_detail TEXT,
    execution_context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (dag_id, dag_run_id, task_id, try_number),
    CHECK (finished_at IS NULL OR finished_at >= started_at)
);
CREATE INDEX IF NOT EXISTS ix_airflow_task_executions_status_started
    ON dataops.airflow_task_executions (status, started_at DESC);
CREATE INDEX IF NOT EXISTS ix_airflow_task_executions_batch
    ON dataops.airflow_task_executions (batch_id);
CREATE INDEX IF NOT EXISTS ix_airflow_task_executions_dag_run
    ON dataops.airflow_task_executions (dag_id, dag_run_id);

CREATE TABLE IF NOT EXISTS dataops.airflow_health_monitor_runs (
    id UUID PRIMARY KEY,
    dag_run_id VARCHAR(250) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status VARCHAR(16) NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')),
    events_found INTEGER NOT NULL DEFAULT 0 CHECK (events_found >= 0),
    error_detail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (finished_at IS NULL OR finished_at >= started_at)
);

CREATE TABLE IF NOT EXISTS dataops.airflow_health_events (
    id UUID PRIMARY KEY,
    monitor_run_id UUID NOT NULL REFERENCES dataops.airflow_health_monitor_runs(id) ON DELETE CASCADE,
    check_type VARCHAR(48) NOT NULL,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    dag_id VARCHAR(250),
    dag_run_id VARCHAR(250),
    task_id VARCHAR(250),
    observed_at TIMESTAMPTZ NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS ix_airflow_health_events_observed
    ON dataops.airflow_health_events (observed_at DESC, severity);
