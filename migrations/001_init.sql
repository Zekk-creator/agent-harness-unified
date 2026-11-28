-- Agent Harness Application Runtime Schema (PostgreSQL 15+)
-- Idempotent initialization migration

CREATE TABLE IF NOT EXISTS harness_sessions (
    session_id      TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL DEFAULT 'default',
    user_id         TEXT NOT NULL DEFAULT 'anonymous',
    title           TEXT NOT NULL DEFAULT '',
    system_prompt   TEXT NOT NULL DEFAULT '',
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_harness_sessions_tenant_user
    ON harness_sessions (tenant_id, user_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS harness_runs (
    run_id          TEXT PRIMARY KEY,
    session_id      TEXT NOT NULL REFERENCES harness_sessions(session_id) ON DELETE CASCADE,
    status          TEXT NOT NULL,
    model           TEXT NOT NULL DEFAULT '',
    current_step    INTEGER NOT NULL DEFAULT 0,
    version         INTEGER NOT NULL DEFAULT 1,
    input_text      TEXT NOT NULL DEFAULT '',
    final_output    TEXT,
    error_code      TEXT,
    error_message   TEXT,
    usage_json      JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_harness_runs_session_started
    ON harness_runs (session_id, started_at DESC);

CREATE INDEX IF NOT EXISTS idx_harness_runs_status
    ON harness_runs (status, updated_at DESC);

CREATE TABLE IF NOT EXISTS harness_messages (
    message_id      TEXT PRIMARY KEY,
    session_id      TEXT NOT NULL REFERENCES harness_sessions(session_id) ON DELETE CASCADE,
    run_id          TEXT REFERENCES harness_runs(run_id) ON DELETE SET NULL,
    seq_no          INTEGER NOT NULL,
    role            TEXT NOT NULL,
    content         TEXT NOT NULL DEFAULT '',
    name            TEXT,
    tool_call_id    TEXT,
    tool_calls_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    pinned          BOOLEAN NOT NULL DEFAULT FALSE,
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_harness_messages_session_seq
    ON harness_messages (session_id, seq_no ASC);

CREATE TABLE IF NOT EXISTS harness_checkpoints (
    checkpoint_id   TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL REFERENCES harness_runs(run_id) ON DELETE CASCADE,
    session_id      TEXT NOT NULL REFERENCES harness_sessions(session_id) ON DELETE CASCADE,
    step            INTEGER NOT NULL,
    status          TEXT NOT NULL,
    state_json      JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_harness_checkpoints_run_step
    ON harness_checkpoints (run_id, step);

CREATE TABLE IF NOT EXISTS harness_approvals (
    approval_id     TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL REFERENCES harness_runs(run_id) ON DELETE CASCADE,
    session_id      TEXT NOT NULL REFERENCES harness_sessions(session_id) ON DELETE CASCADE,
    step            INTEGER NOT NULL,
    tool_call_id    TEXT NOT NULL,
    tool_name       TEXT NOT NULL,
    arguments_json  JSONB NOT NULL DEFAULT '{}'::jsonb,
    risk_level      TEXT NOT NULL,
    reason          TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL DEFAULT 'pending',
    reviewer        TEXT,
    review_comment  TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    decided_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_harness_approvals_run_status
    ON harness_approvals (run_id, status);

CREATE TABLE IF NOT EXISTS harness_trace_spans (
    span_id         TEXT PRIMARY KEY,
    trace_id        TEXT NOT NULL,
    parent_span_id  TEXT,
    run_id          TEXT NOT NULL REFERENCES harness_runs(run_id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    kind            TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'ok',
    attributes_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at      TIMESTAMPTZ NOT NULL,
    ended_at        TIMESTAMPTZ,
    duration_ms     DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_harness_trace_spans_run_started
    ON harness_trace_spans (run_id, started_at ASC);

CREATE INDEX IF NOT EXISTS idx_harness_trace_spans_trace
    ON harness_trace_spans (trace_id, started_at ASC);
