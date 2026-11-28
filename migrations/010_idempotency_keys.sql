-- API 幂等键 -> run_id 映射；不设 FK，因为记录先于 run 创建以抢占并发请求。
CREATE TABLE IF NOT EXISTS harness_idempotency_keys (
    tenant_id       TEXT NOT NULL,
    scope           TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    run_id          TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, scope, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_harness_idempotency_created
    ON harness_idempotency_keys (created_at);
