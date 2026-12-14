CREATE TABLE IF NOT EXISTS control.pipeline_runs (
    run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_name VARCHAR(128) NOT NULL,
    reporting_period CHAR(7),
    status VARCHAR(24) NOT NULL CHECK (status IN ('STARTED', 'SUCCEEDED', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMPTZ,
    source_row_count BIGINT,
    silver_row_count BIGINT,
    quarantined_row_count BIGINT,
    warehouse_row_count BIGINT,
    error_message TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS ix_pipeline_runs_name_started
    ON control.pipeline_runs (pipeline_name, started_at DESC);
