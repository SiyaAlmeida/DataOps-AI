CREATE TABLE IF NOT EXISTS dataops.cdc_connectors (
    connector_name VARCHAR(160) PRIMARY KEY,
    connector_type VARCHAR(80) NOT NULL,
    status VARCHAR(32) NOT NULL,
    topic_prefix VARCHAR(160) NOT NULL,
    last_checked_at TIMESTAMPTZ,
    connector_state JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_detail TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dataops.cdc_consumer_status (
    consumer_group VARCHAR(200) PRIMARY KEY,
    status VARCHAR(32) NOT NULL,
    host_name VARCHAR(240),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    events_processed BIGINT NOT NULL DEFAULT 0 CHECK (events_processed >= 0),
    events_rejected BIGINT NOT NULL DEFAULT 0 CHECK (events_rejected >= 0),
    duplicate_events BIGINT NOT NULL DEFAULT 0 CHECK (duplicate_events >= 0),
    last_event_at TIMESTAMPTZ,
    last_error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dataops.cdc_consumer_offsets (
    consumer_group VARCHAR(200) NOT NULL,
    topic VARCHAR(249) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    last_processed_offset BIGINT NOT NULL CHECK (last_processed_offset >= 0),
    last_event_id VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, topic, partition_id)
);

CREATE TABLE IF NOT EXISTS dataops.cdc_events (
    event_id VARCHAR(64) PRIMARY KEY,
    dataset_name VARCHAR(160) NOT NULL,
    operation VARCHAR(24) NOT NULL,
    event_key JSONB NOT NULL DEFAULT '{}'::jsonb,
    topic VARCHAR(249) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    offset_id BIGINT NOT NULL CHECK (offset_id >= 0),
    event_timestamp TIMESTAMPTZ,
    source_timestamp_ms BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(24) NOT NULL CHECK (status IN ('processed', 'rejected', 'duplicate')),
    bronze_path TEXT,
    error_detail TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (topic, partition_id, offset_id)
);
CREATE INDEX IF NOT EXISTS ix_cdc_events_dataset_received
    ON dataops.cdc_events (dataset_name, received_at DESC);
CREATE INDEX IF NOT EXISTS ix_cdc_events_status_received
    ON dataops.cdc_events (status, received_at DESC);

CREATE TABLE IF NOT EXISTS dataops.cdc_current_state (
    dataset_name VARCHAR(160) NOT NULL,
    record_key VARCHAR(1000) NOT NULL,
    row_data JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    source_timestamp_ms BIGINT NOT NULL DEFAULT 0,
    source_position BIGINT NOT NULL DEFAULT 0,
    topic VARCHAR(249) NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_name, record_key)
);
CREATE INDEX IF NOT EXISTS ix_cdc_current_state_active
    ON dataops.cdc_current_state (dataset_name, updated_at DESC)
    WHERE NOT is_deleted;
