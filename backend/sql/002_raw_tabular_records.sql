CREATE TABLE IF NOT EXISTS raw.tabular_records (
    record_id     BIGSERIAL PRIMARY KEY,
    run_id        UUID NOT NULL REFERENCES audit.ingestion_runs(run_id) ON DELETE CASCADE,
    source_name   TEXT NOT NULL,
    source_file   TEXT NOT NULL,
    row_number    INTEGER NOT NULL,
    record_data   JSONB NOT NULL,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_tabular_run_id
    ON raw.tabular_records (run_id);
