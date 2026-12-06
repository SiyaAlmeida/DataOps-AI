CREATE TABLE IF NOT EXISTS dataops.quality_rules (
    rule_key VARCHAR(160) PRIMARY KEY,
    dataset_name VARCHAR(160) NOT NULL,
    rule_name VARCHAR(240) NOT NULL,
    rule_type VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('critical', 'high', 'medium', 'low')),
    configuration JSONB NOT NULL DEFAULT '{}'::jsonb,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dataops.quality_check_runs (
    id UUID PRIMARY KEY,
    dataset_name VARCHAR(160) NOT NULL,
    layer VARCHAR(16) NOT NULL CHECK (layer IN ('source', 'bronze', 'silver', 'gold', 'pipeline')),
    batch_id UUID REFERENCES dataops.ingestion_batches(id) ON DELETE SET NULL,
    pipeline_run_id UUID REFERENCES dataops.pipeline_runs(id) ON DELETE SET NULL,
    pipeline_execution_ref VARCHAR(500),
    status VARCHAR(16) NOT NULL CHECK (status IN ('running', 'passed', 'warning', 'failed', 'error')),
    records_evaluated BIGINT NOT NULL DEFAULT 0 CHECK (records_evaluated >= 0),
    records_passed BIGINT NOT NULL DEFAULT 0 CHECK (records_passed >= 0),
    records_failed BIGINT NOT NULL DEFAULT 0 CHECK (records_failed >= 0),
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    duration_seconds DOUBLE PRECISION,
    error_detail TEXT,
    execution_context JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (finished_at IS NULL OR finished_at >= started_at)
);
CREATE INDEX IF NOT EXISTS ix_quality_check_runs_dataset_time
    ON dataops.quality_check_runs (dataset_name, layer, started_at DESC);
CREATE INDEX IF NOT EXISTS ix_quality_check_runs_pipeline
    ON dataops.quality_check_runs (pipeline_run_id, started_at DESC);
CREATE INDEX IF NOT EXISTS ix_quality_check_runs_batch
    ON dataops.quality_check_runs (batch_id, started_at DESC);
ALTER TABLE dataops.quality_check_runs
    ADD COLUMN IF NOT EXISTS pipeline_execution_ref VARCHAR(500);

CREATE TABLE IF NOT EXISTS dataops.quality_check_results (
    id UUID PRIMARY KEY,
    check_run_id UUID NOT NULL REFERENCES dataops.quality_check_runs(id) ON DELETE CASCADE,
    rule_key VARCHAR(160) NOT NULL REFERENCES dataops.quality_rules(rule_key) ON DELETE RESTRICT,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('critical', 'high', 'medium', 'low')),
    status VARCHAR(16) NOT NULL CHECK (status IN ('passed', 'warning', 'failed', 'error')),
    records_evaluated BIGINT NOT NULL DEFAULT 0 CHECK (records_evaluated >= 0),
    records_passed BIGINT NOT NULL DEFAULT 0 CHECK (records_passed >= 0),
    records_failed BIGINT NOT NULL DEFAULT 0 CHECK (records_failed >= 0),
    failure_percentage DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (failure_percentage >= 0),
    warning_threshold DOUBLE PRECISION,
    failure_threshold DOUBLE PRECISION,
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    sample_failures JSONB NOT NULL DEFAULT '[]'::jsonb,
    error_detail TEXT,
    executed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (check_run_id, rule_key)
);
CREATE INDEX IF NOT EXISTS ix_quality_check_results_rule_status
    ON dataops.quality_check_results (rule_key, status, executed_at DESC);

CREATE TABLE IF NOT EXISTS dataops.quality_issues (
    id UUID PRIMARY KEY,
    fingerprint VARCHAR(64) NOT NULL,
    dataset_name VARCHAR(160) NOT NULL,
    layer VARCHAR(16) NOT NULL CHECK (layer IN ('source', 'bronze', 'silver', 'gold', 'pipeline')),
    batch_id UUID REFERENCES dataops.ingestion_batches(id) ON DELETE SET NULL,
    pipeline_run_id UUID REFERENCES dataops.pipeline_runs(id) ON DELETE SET NULL,
    pipeline_execution_ref VARCHAR(500),
    rule_key VARCHAR(160) NOT NULL REFERENCES dataops.quality_rules(rule_key) ON DELETE RESTRICT,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('critical', 'high', 'medium', 'low')),
    status VARCHAR(16) NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'acknowledged', 'resolved', 'ignored')),
    issue_detail JSONB NOT NULL DEFAULT '{}'::jsonb,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    occurrence_count BIGINT NOT NULL DEFAULT 1 CHECK (occurrence_count > 0),
    acknowledged_at TIMESTAMPTZ,
    resolved_at TIMESTAMPTZ,
    resolution_notes TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_quality_issues_active_fingerprint
    ON dataops.quality_issues (fingerprint)
    WHERE status IN ('open', 'acknowledged');
CREATE INDEX IF NOT EXISTS ix_quality_issues_dataset_status
    ON dataops.quality_issues (dataset_name, status, severity, last_seen_at DESC);
ALTER TABLE dataops.quality_issues
    ADD COLUMN IF NOT EXISTS pipeline_execution_ref VARCHAR(500);

CREATE TABLE IF NOT EXISTS dataops.dataset_observations (
    id UUID PRIMARY KEY,
    dataset_name VARCHAR(160) NOT NULL,
    layer VARCHAR(16) NOT NULL CHECK (layer IN ('source', 'bronze', 'silver', 'gold', 'pipeline')),
    batch_id UUID REFERENCES dataops.ingestion_batches(id) ON DELETE SET NULL,
    pipeline_run_id UUID REFERENCES dataops.pipeline_runs(id) ON DELETE SET NULL,
    metric_name VARCHAR(160) NOT NULL,
    metric_value DOUBLE PRECISION,
    status VARCHAR(16) NOT NULL CHECK (status IN ('ok', 'warning', 'critical', 'changed')),
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_dataset_observations_metric_time
    ON dataops.dataset_observations (dataset_name, layer, metric_name, observed_at DESC);

CREATE TABLE IF NOT EXISTS dataops.dataset_schema_snapshots (
    id UUID PRIMARY KEY,
    dataset_name VARCHAR(160) NOT NULL,
    layer VARCHAR(16) NOT NULL CHECK (layer IN ('source', 'bronze', 'silver', 'gold')),
    batch_id UUID REFERENCES dataops.ingestion_batches(id) ON DELETE SET NULL,
    schema_fingerprint VARCHAR(64) NOT NULL,
    schema_definition JSONB NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (dataset_name, layer, schema_fingerprint)
);
CREATE INDEX IF NOT EXISTS ix_dataset_schema_snapshots_latest
    ON dataops.dataset_schema_snapshots (dataset_name, layer, captured_at DESC);
