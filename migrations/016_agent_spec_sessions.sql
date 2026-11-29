-- AgentSpec binding: sessions pin the exact spec version and a resolved snapshot
-- so later registry/deploy changes do not silently alter existing conversations.
ALTER TABLE harness_sessions
    ADD COLUMN IF NOT EXISTS agent_id TEXT,
    ADD COLUMN IF NOT EXISTS agent_version TEXT,
    ADD COLUMN IF NOT EXISTS agent_spec JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS agent_spec_hash TEXT;

CREATE INDEX IF NOT EXISTS idx_harness_sessions_agent
    ON harness_sessions (tenant_id, agent_id, agent_version);
