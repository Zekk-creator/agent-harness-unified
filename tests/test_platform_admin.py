"""全局 Agent 目录只能由平台管理员写入，租户 admin Key 不行。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import unittest

import jwt
from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings, JWTSettings
from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.types import ApiKey
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage

SECRET = "platform-admin-test-secret-32-bytes"
ISSUER = "platform-admin"
AUDIENCE = "platform-admin-api"


def make_token(user: str, roles: tuple[str, ...]) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": user,
            "tenant_id": "acme",
            "roles": list(roles),
            "iss": ISSUER,
            "aud": AUDIENCE,
            "exp": now + timedelta(hours=1),
        },
        SECRET,
        algorithm="HS256",
    )


def spec_payload(agent_id: str = "ops-copilot") -> dict:
    return {
        "spec": {
            "agent_id": agent_id,
            "version": "1",
            "system_prompt": "You are an operations assistant.",
            "tools": ["calculator"],
        }
    }


class TestPlatformAdminWithDBKeys(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.tenant_admin_key = generate_api_key("acme")
        self.platform_admin_key = generate_api_key("acme")
        for raw_key, name, roles in (
            (self.tenant_admin_key, "tenant-admin", ("ops", "admin")),
            (self.platform_admin_key, "platform-admin", ("platform-admin",)),
        ):
            asyncio.run(
                self.storage.create_api_key(
                    ApiKey(
                        tenant_id="acme",
                        name=name,
                        key_hash=hash_api_key(raw_key),
                        roles=roles,
                    )
                )
            )
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                auth_required=True,
                platform_admin_role="platform-admin",
            ),
            storage=self.storage,
            provider=MockProvider(),
        )
        self.client = TestClient(create_app(container))

    def test_tenant_admin_key_cannot_publish_global_catalog(self) -> None:
        denied = self.client.post(
            "/v1/admin/agents",
            headers={"X-API-Key": self.tenant_admin_key},
            json=spec_payload(),
        )
        self.assertEqual(denied.status_code, 403)

        allowed = self.client.post(
            "/v1/admin/agents",
            headers={"X-API-Key": self.platform_admin_key},
            json=spec_payload(),
        )
        self.assertEqual(allowed.status_code, 201, allowed.text)

        # 租户 admin Key 也不能停用或读取管理视图。
        self.assertEqual(
            self.client.get(
                "/v1/admin/agents", headers={"X-API-Key": self.tenant_admin_key}
            ).status_code,
            403,
        )
        self.assertEqual(
            self.client.post(
                "/v1/admin/agents/ops-copilot/1/disable",
                headers={"X-API-Key": self.tenant_admin_key},
            ).status_code,
            403,
        )


class TestPlatformAdminWithJWT(unittest.TestCase):
    def setUp(self) -> None:
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                auth_required=True,
                platform_admin_role="platform-admin",
                jwt=JWTSettings(
                    enabled=True,
                    secret=SECRET,
                    algorithm="HS256",
                    issuer=ISSUER,
                    audience=AUDIENCE,
                    admin_role="admin",
                ),
            ),
            storage=InMemoryStorage(),
            provider=MockProvider(),
        )
        self.client = TestClient(create_app(container))

    def _headers(self, roles: tuple[str, ...]) -> dict[str, str]:
        return {"Authorization": f"Bearer {make_token('root', roles)}"}

    def test_jwt_tenant_admin_is_not_platform_admin(self) -> None:
        denied = self.client.post(
            "/v1/admin/agents",
            headers=self._headers(("admin",)),
            json=spec_payload(),
        )
        self.assertEqual(denied.status_code, 403)

        allowed = self.client.post(
            "/v1/admin/agents",
            headers=self._headers(("platform-admin",)),
            json=spec_payload(),
        )
        self.assertEqual(allowed.status_code, 201, allowed.text)


if __name__ == "__main__":
    unittest.main()
