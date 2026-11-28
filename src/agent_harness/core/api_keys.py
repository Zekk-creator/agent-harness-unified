"""API Key 生成与哈希（数据库只存 hash）。"""

from __future__ import annotations

import hashlib
import secrets


def hash_api_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def generate_api_key(tenant_id: str) -> str:
    return f"hk_{tenant_id}_{secrets.token_urlsafe(32)}"
