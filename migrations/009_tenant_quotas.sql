-- 租户配额、用量与固定窗口限流。
CREATE TABLE IF NOT EXISTS harness_tenant_quotas (
    tenant_id              TEXT PRIMARY KEY,
    max_concurrent_runs    INTEGER NOT NULL DEFAULT 0,
    max_requests_per_minute INTEGER NOT NULL DEFAULT 0,
    max_tokens_per_day     BIGINT NOT NULL DEFAULT 0,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS harness_tenant_usage (
    tenant_id   TEXT NOT NULL,
    usage_date  DATE NOT NULL,
    runs_count  INTEGER NOT NULL DEFAULT 0,
    tokens_used BIGINT NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, usage_date)
);

CREATE TABLE IF NOT EXISTS harness_rate_limit_windows (
    tenant_id    TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    count        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_harness_rate_limit_windows_start
    ON harness_rate_limit_windows (window_start);
