-- 审批流：申请人、超时、升级。
ALTER TABLE harness_approvals
    ADD COLUMN IF NOT EXISTS requester_id TEXT NOT NULL DEFAULT '';

ALTER TABLE harness_approvals
    ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;

ALTER TABLE harness_approvals
    ADD COLUMN IF NOT EXISTS escalated_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_harness_approvals_status_expires
    ON harness_approvals (status, expires_at);
