-- Durable lifecycle event log for async runs (token deltas excluded by worker).
CREATE TABLE IF NOT EXISTS harness_run_events (
    run_id      TEXT NOT NULL REFERENCES harness_runs(run_id) ON DELETE CASCADE,
    seq         BIGINT NOT NULL,
    event       TEXT NOT NULL,
    step        INTEGER NOT NULL DEFAULT 0,
    data_json   JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_harness_run_events_created
    ON harness_run_events (created_at);

ALTER TABLE harness_run_events ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON harness_run_events;
CREATE POLICY tenant_isolation ON harness_run_events
    USING (EXISTS (
        SELECT 1 FROM harness_runs r
        JOIN harness_sessions s ON s.session_id = r.session_id
        WHERE r.run_id = harness_run_events.run_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_runs r
        JOIN harness_sessions s ON s.session_id = r.session_id
        WHERE r.run_id = harness_run_events.run_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));
