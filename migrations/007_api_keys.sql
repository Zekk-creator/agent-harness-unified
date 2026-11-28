-- 按租户签发的 API Key；只存 SHA-256 hash，明文只在创建时返回一次。
CREATE TABLE IF NOT EXISTS harness_api_keys (
    key_id       TEXT PRIMARY KEY,
    tenant_id    TEXT NOT NULL,
    name         TEXT NOT NULL,
    key_hash     TEXT NOT NULL UNIQUE,
    roles        JSONB NOT NULL DEFAULT '["user"]'::jsonb,
    active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_used_at TIMESTAMPTZ,
    expires_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_harness_api_keys_tenant
    ON harness_api_keys (tenant_id, active);
