-- 会话内消息序号唯一约束：防止并发 append_message 时
-- `SELECT COALESCE(MAX(seq_no), 0) + 1` 产生重复序号。
-- 对应的写路径已在 append_message 内加 pg_advisory_xact_lock(hashtext(session_id))。

DROP INDEX IF EXISTS idx_harness_messages_session_seq;

CREATE UNIQUE INDEX IF NOT EXISTS idx_harness_messages_session_seq_unique
    ON harness_messages (session_id, seq_no);
