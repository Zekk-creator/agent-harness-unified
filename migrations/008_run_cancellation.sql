-- Run 协作式取消：API/其他副本写 cancel_requested，执行进程在步/工具边界检查。
ALTER TABLE harness_runs
    ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE harness_runs
    ADD COLUMN IF NOT EXISTS cancelled_at TIMESTAMPTZ;
