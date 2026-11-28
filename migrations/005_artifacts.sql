-- 超长工具输出的外部工件存储：模型只拿到 preview + artifact_id，
-- 通过 read_artifact 分页读取完整内容。内容在写入前已完成 PII 脱敏。
CREATE TABLE IF NOT EXISTS harness_artifacts (
    artifact_id     TEXT PRIMARY KEY,
    session_id      TEXT NOT NULL REFERENCES harness_sessions(session_id) ON DELETE CASCADE,
    run_id          TEXT REFERENCES harness_runs(run_id) ON DELETE SET NULL,
    content         TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_harness_artifacts_session_created
    ON harness_artifacts (session_id, created_at DESC);
