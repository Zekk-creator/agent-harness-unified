-- 高危工具执行流水：同一次 run 的同一个 tool_call 只会产生一条记录。
-- status=started 表示"已开始执行但结果未知"；恢复时禁止重复执行，改为提示业务按幂等键核对。
CREATE TABLE IF NOT EXISTS harness_tool_invocations (
    invocation_id   TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL REFERENCES harness_runs(run_id) ON DELETE CASCADE,
    session_id      TEXT NOT NULL REFERENCES harness_sessions(session_id) ON DELETE CASCADE,
    tool_call_id    TEXT NOT NULL,
    tool_name       TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'started',
    output          TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_harness_tool_invocations_run_call
    ON harness_tool_invocations (run_id, tool_call_id);

CREATE INDEX IF NOT EXISTS idx_harness_tool_invocations_run_status
    ON harness_tool_invocations (run_id, status);
