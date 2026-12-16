ALTER TABLE control.pipeline_runs
    ADD COLUMN IF NOT EXISTS run_mode VARCHAR(16) NOT NULL DEFAULT 'incremental';
ALTER TABLE control.pipeline_runs
    ADD COLUMN IF NOT EXISTS requested_start_date DATE;
ALTER TABLE control.pipeline_runs
    ADD COLUMN IF NOT EXISTS requested_end_date DATE;
ALTER TABLE control.pipeline_runs
    ADD COLUMN IF NOT EXISTS duration_ms BIGINT;
ALTER TABLE control.pipeline_runs
    ADD COLUMN IF NOT EXISTS failure_stage VARCHAR(128);

CREATE TABLE IF NOT EXISTS control.pipeline_stages (
    stage_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES control.pipeline_runs(run_id) ON DELETE CASCADE,
    stage_name VARCHAR(128) NOT NULL,
    status VARCHAR(24) NOT NULL CHECK (status IN ('STARTED', 'SUCCEEDED', 'FAILED', 'SKIPPED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    duration_ms BIGINT,
    input_row_count BIGINT,
    output_row_count BIGINT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_message TEXT,
    UNIQUE (run_id, stage_name)
);

CREATE TABLE IF NOT EXISTS control.source_manifest (
    bucket_name VARCHAR(128) NOT NULL,
    object_key TEXT NOT NULL,
    etag VARCHAR(128) NOT NULL,
    object_size BIGINT NOT NULL,
    last_modified TIMESTAMPTZ,
    schema_hash CHAR(64),
    silver_run_id VARCHAR(128),
    pipeline_run_id BIGINT REFERENCES control.pipeline_runs(run_id),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(24) NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (bucket_name, object_key)
);

CREATE TABLE IF NOT EXISTS control.source_schema_history (
    schema_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    bucket_name VARCHAR(128) NOT NULL,
    object_key TEXT NOT NULL,
    schema_hash CHAR(64) NOT NULL,
    schema_json JSONB NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (bucket_name, object_key, schema_hash)
);

CREATE TABLE IF NOT EXISTS control.data_reconciliation (
    reconciliation_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id BIGINT NOT NULL REFERENCES control.pipeline_runs(run_id) ON DELETE CASCADE,
    reporting_period CHAR(7) NOT NULL,
    source_rows BIGINT NOT NULL,
    deduplicated_rows BIGINT NOT NULL,
    silver_rows BIGINT NOT NULL,
    quarantined_rows BIGINT NOT NULL,
    warehouse_rows BIGINT NOT NULL,
    weather_silver_rows BIGINT,
    weather_warehouse_rows BIGINT,
    reconciled BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (run_id, reporting_period)
);

CREATE INDEX IF NOT EXISTS ix_pipeline_stages_run
    ON control.pipeline_stages (run_id, started_at);
CREATE INDEX IF NOT EXISTS ix_source_manifest_processed
    ON control.source_manifest (processed_at DESC);
CREATE INDEX IF NOT EXISTS ix_reconciliation_period
    ON control.data_reconciliation (reporting_period, created_at DESC);
