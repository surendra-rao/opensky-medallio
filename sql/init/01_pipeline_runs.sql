-- Audit table: one row per ingestion run, INCLUDING failed and skipped runs.
-- Runs automatically the first time the Postgres container starts with an
-- empty volume (/docker-entrypoint-initdb.d). To re-run: docker compose down -v.

CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id        TEXT        PRIMARY KEY,          -- same id as the Bronze envelope / file name
    pipeline      TEXT        NOT NULL,             -- e.g. 'bronze_ingest'
    started_at    TIMESTAMPTZ NOT NULL,
    finished_at   TIMESTAMPTZ,                      -- NULL while running (or if the process died)
    status        TEXT        NOT NULL
                  CHECK (status IN ('running', 'success', 'skipped', 'failed')),
    record_count  INTEGER,                          -- aircraft in the snapshot
    credits_left  INTEGER,                          -- X-Rate-Limit-Remaining
    object_key    TEXT,                             -- where the Bronze file landed
    error         TEXT,                             -- message when not 'success'
    duration_ms   INTEGER GENERATED ALWAYS AS (
                      (EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000)::INTEGER
                  ) STORED
);

-- Health queries filter and sort by time ("last 24h", gaps between runs)
CREATE INDEX IF NOT EXISTS ix_pipeline_runs_started_at
    ON audit.pipeline_runs (pipeline, started_at DESC);
