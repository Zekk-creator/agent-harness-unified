-- 会话级 PII 映射表（明文↔占位符）。
-- 生产部署应对该列做加密（KMS/信封加密）或迁移到独立密钥存储。
ALTER TABLE harness_sessions
    ADD COLUMN IF NOT EXISTS pii_vault JSONB NOT NULL DEFAULT '{}'::jsonb;
