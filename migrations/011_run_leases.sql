-- 后台 worker 的 run 租约；崩溃后租约过期可被其他 worker 回收。
ALTER TABLE harness_runs
    ADD COLUMN IF NOT EXISTS lease_owner TEXT;

ALTER TABLE harness_runs
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;

ALTER TABLE harness_runs
    ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_harness_runs_queue
    ON harness_runs (status, started_at);
