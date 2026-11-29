-- Tenant-level AgentSpec allowlist.
-- No rows for a tenant => legacy allow-all. Any row (even disabled) activates the
-- allowlist, so agents must be granted explicitly. versions=[] means all versions.
CREATE TABLE IF NOT EXISTS harness_tenant_agents (
    tenant_id   TEXT NOT NULL,
    agent_id    TEXT NOT NULL,
    versions    JSONB NOT NULL DEFAULT '[]'::jsonb,
    enabled     BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, agent_id)
);

CREATE INDEX IF NOT EXISTS idx_harness_tenant_agents_tenant
    ON harness_tenant_agents (tenant_id);

ALTER TABLE harness_tenant_agents ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON harness_tenant_agents;
CREATE POLICY tenant_isolation ON harness_tenant_agents
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
