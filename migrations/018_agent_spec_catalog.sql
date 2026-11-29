-- Global DB-backed AgentSpec catalog.
-- Rows are immutable by (agent_id, version); status controls visibility.
-- No RLS here: this is a platform catalog, gated by admin API/CLI and filtered
-- per tenant by harness_tenant_agents.
CREATE TABLE IF NOT EXISTS harness_agent_specs (
    agent_id    TEXT NOT NULL,
    version     TEXT NOT NULL,
    spec        JSONB NOT NULL,
    status      TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active', 'disabled')),
    created_by  TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (agent_id, version)
);

CREATE INDEX IF NOT EXISTS idx_harness_agent_specs_status
    ON harness_agent_specs (status, agent_id, version);
