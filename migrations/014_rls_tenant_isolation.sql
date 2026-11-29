-- Tenant isolation defense-in-depth.
-- Policies are intentionally not FORCEd: the migration owner keeps full access.
-- Production should connect the API with a non-owner role (and the worker with
-- BYPASSRLS or a tenant-scoped service role) for these policies to apply.
--
-- Re-runnable: migrations are applied in lexical order on every `harness migrate`,
-- so existing policies are dropped before being recreated.

DROP POLICY IF EXISTS tenant_isolation ON harness_sessions;
DROP POLICY IF EXISTS tenant_isolation ON harness_api_keys;
DROP POLICY IF EXISTS tenant_isolation ON harness_tenant_quotas;
DROP POLICY IF EXISTS tenant_isolation ON harness_tenant_usage;
DROP POLICY IF EXISTS tenant_isolation ON harness_rate_limit_windows;
DROP POLICY IF EXISTS tenant_isolation ON harness_idempotency_keys;
DROP POLICY IF EXISTS tenant_isolation ON harness_messages;
DROP POLICY IF EXISTS tenant_isolation ON harness_runs;
DROP POLICY IF EXISTS tenant_isolation ON harness_checkpoints;
DROP POLICY IF EXISTS tenant_isolation ON harness_approvals;
DROP POLICY IF EXISTS tenant_isolation ON harness_artifacts;
DROP POLICY IF EXISTS tenant_isolation ON harness_tool_invocations;
DROP POLICY IF EXISTS tenant_isolation ON harness_trace_spans;

ALTER TABLE harness_sessions ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_sessions
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE harness_api_keys ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_api_keys
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE harness_tenant_quotas ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_tenant_quotas
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE harness_tenant_usage ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_tenant_usage
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE harness_rate_limit_windows ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_rate_limit_windows
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE harness_idempotency_keys ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_idempotency_keys
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

-- Tables linked through sessions.
ALTER TABLE harness_messages ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_messages
    USING (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_messages.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_messages.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));

ALTER TABLE harness_runs ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_runs
    USING (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_runs.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_runs.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));

ALTER TABLE harness_checkpoints ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_checkpoints
    USING (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_checkpoints.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_checkpoints.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));

ALTER TABLE harness_approvals ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_approvals
    USING (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_approvals.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_approvals.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));

ALTER TABLE harness_artifacts ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_artifacts
    USING (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_artifacts.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_artifacts.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));

ALTER TABLE harness_tool_invocations ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_tool_invocations
    USING (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_tool_invocations.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_sessions s
        WHERE s.session_id = harness_tool_invocations.session_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));

ALTER TABLE harness_trace_spans ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON harness_trace_spans
    USING (EXISTS (
        SELECT 1 FROM harness_runs r
        JOIN harness_sessions s ON s.session_id = r.session_id
        WHERE r.run_id = harness_trace_spans.run_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ))
    WITH CHECK (EXISTS (
        SELECT 1 FROM harness_runs r
        JOIN harness_sessions s ON s.session_id = r.session_id
        WHERE r.run_id = harness_trace_spans.run_id
          AND s.tenant_id = current_setting('app.tenant_id', true)
    ));
