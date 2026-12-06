ALTER TABLE dataops.ingestion_batches
    ADD COLUMN IF NOT EXISTS ingestion_mode VARCHAR(16) NOT NULL DEFAULT 'full',
    ADD COLUMN IF NOT EXISTS records_updated BIGINT NOT NULL DEFAULT 0 CHECK (records_updated >= 0),
    ADD COLUMN IF NOT EXISTS records_skipped BIGINT NOT NULL DEFAULT 0 CHECK (records_skipped >= 0),
    ADD COLUMN IF NOT EXISTS watermark_before TEXT,
    ADD COLUMN IF NOT EXISTS watermark_after TEXT,
    ADD COLUMN IF NOT EXISTS error_detail TEXT,
    ADD COLUMN IF NOT EXISTS source_context JSONB NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE dataops.pipeline_runs
    ADD COLUMN IF NOT EXISTS records_rejected BIGINT NOT NULL DEFAULT 0 CHECK (records_rejected >= 0),
    ADD COLUMN IF NOT EXISTS records_skipped BIGINT NOT NULL DEFAULT 0 CHECK (records_skipped >= 0);

ALTER TABLE dataops.pipeline_runs DROP CONSTRAINT IF EXISTS pipeline_runs_status_check;
ALTER TABLE dataops.pipeline_runs
    ADD CONSTRAINT pipeline_runs_status_check
    CHECK (status IN ('queued', 'running', 'succeeded', 'partial', 'failed', 'cancelled'));

ALTER TABLE dataops.rejected_records
    ADD COLUMN IF NOT EXISTS source_locator TEXT;
