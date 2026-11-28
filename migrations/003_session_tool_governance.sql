-- 会话级工具治理字段：
--   allowed_tools: NULL 表示不限制（兼容旧会话）；显式数组表示最小权限白名单。
--   user_roles:    该会话用户的角色集合，用于工具 required_roles 校验。
ALTER TABLE harness_sessions
    ADD COLUMN IF NOT EXISTS allowed_tools JSONB;

ALTER TABLE harness_sessions
    ADD COLUMN IF NOT EXISTS user_roles JSONB NOT NULL DEFAULT '["user"]'::jsonb;
