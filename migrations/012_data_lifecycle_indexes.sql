-- 数据保留/清理相关索引。
CREATE INDEX IF NOT EXISTS idx_harness_sessions_updated_at
    ON harness_sessions (updated_at);

CREATE INDEX IF NOT EXISTS idx_harness_idempotency_created
    ON harness_idempotency_keys (created_at);
