"""按租户签发 API Key 的存储、鉴权与角色绑定测试。"""

from __future__ import annotations

import asyncio
import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.errors import ConflictError
from agent_harness.core.types import ApiKey
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestApiKeyStorage(unittest.IsolatedAsyncioTestCase):
    async def test_create_lookup_list_touch_revoke(self) -> None:
        storage = InMemoryStorage()
        raw = generate_api_key("acme")
        api_key = ApiKey(
            tenant_id="acme",
            name="ci",
            key_hash=hash_api_key(raw),
            roles=("ops",),
        )
        created = await storage.create_api_key(api_key)
        self.assertEqual(created.key_id, api_key.key_id)
        self.assertNotIn("key_hash", created.to_dict())

        found = await storage.get_api_key_by_hash(hash_api_key(raw))
        self.assertIsNotNone(found)
        self.assertEqual(found.tenant_id, "acme")
        self.assertEqual(found.roles, ("ops",))

        with self.assertRaises(ConflictError):
            await storage.create_api_key(api_key)

        listed = await storage.list_api_keys("acme")
        self.assertEqual(len(listed), 1)
        self.assertEqual(await storage.list_api_keys("other"), [])

        await storage.touch_api_key(api_key.key_id)
        touched = await storage.get_api_key_by_hash(hash_api_key(raw))
        self.assertIsNotNone(touched.last_used_at)

        await storage.revoke_api_key(api_key.key_id)
        revoked = await storage.get_api_key_by_hash(hash_api_key(raw))
        self.assertFalse(revoked.active)


class TestPerTenantApiKeyHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.settings = HarnessSettings(
            storage_backend="memory",
            provider="mock",
            auth_required=True,
        )
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        self.raw_acme = generate_api_key("acme")
        self.raw_other = generate_api_key("other")
        asyncio.run(
            self.storage.create_api_key(
                ApiKey(
                    tenant_id="acme",
                    name="acme-key",
                    key_hash=hash_api_key(self.raw_acme),
                    roles=("ops",),
                )
            )
        )
        asyncio.run(
            self.storage.create_api_key(
                ApiKey(
                    tenant_id="other",
                    name="other-key",
                    key_hash=hash_api_key(self.raw_other),
                    roles=("user",),
                )
            )
        )
        container = build_container(
            settings=self.settings,
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))

    def test_key_derives_tenant_and_roles(self) -> None:
        self.assertEqual(self.client.get("/v1/sessions").status_code, 401)
        self.assertEqual(
            self.client.get(
                "/v1/sessions", headers={"X-API-Key": "hk_wrong"}
            ).status_code,
            401,
        )

        created = self.client.post(
            "/v1/sessions",
            headers={
                "X-API-Key": self.raw_acme,
                "X-User-Roles": "admin",  # 必须被密钥角色覆盖
                "X-User-Id": "u1",
            },
            json={"tenant_id": "spoofed", "title": "acme-session"},
        )
        self.assertEqual(created.status_code, 201)
        session = created.json()
        self.assertEqual(session["tenant_id"], "acme")
        self.assertEqual(session["user_roles"], ["ops"])
        session_id = session["session_id"]

        acme_headers = {"X-API-Key": self.raw_acme}
        other_headers = {"X-API-Key": self.raw_other}
        self.assertEqual(
            self.client.get(f"/v1/sessions/{session_id}", headers=acme_headers).status_code,
            200,
        )
        self.assertEqual(
            self.client.get(f"/v1/sessions/{session_id}", headers=other_headers).status_code,
            404,
        )
        self.assertEqual(
            self.client.get(
                f"/v1/sessions/{session_id}",
                headers={**acme_headers, "X-Tenant-Id": "other"},
            ).status_code,
            403,
        )

    def test_revoked_key_is_rejected(self) -> None:
        key = asyncio.run(self.storage.get_api_key_by_hash(hash_api_key(self.raw_acme)))
        asyncio.run(self.storage.revoke_api_key(key.key_id))
        self.assertEqual(
            self.client.get(
                "/v1/sessions", headers={"X-API-Key": self.raw_acme}
            ).status_code,
            401,
        )


if __name__ == "__main__":
    unittest.main()
