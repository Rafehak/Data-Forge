CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.ingestion_runs (
    run_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_name      TEXT NOT NULL,
    pipeline_stage   TEXT NOT NULL DEFAULT 'ingest',
    status           TEXT NOT NULL DEFAULT 'running',
    rows_received    INTEGER NOT NULL DEFAULT 0,
    rows_accepted    INTEGER NOT NULL DEFAULT 0,
    rows_quarantined INTEGER NOT NULL DEFAULT 0,
    error_summary    TEXT,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at      TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS audit.quarantine_records (
    quarantine_id    BIGSERIAL PRIMARY KEY,
    run_id           UUID NOT NULL REFERENCES audit.ingestion_runs(run_id) ON DELETE CASCADE,
    source_name      TEXT NOT NULL,
    payload          JSONB NOT NULL,
    failure_reason   TEXT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ingestion_runs_source_started
    ON audit.ingestion_runs (source_name, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_quarantine_run_id
    ON audit.quarantine_records (run_id);
