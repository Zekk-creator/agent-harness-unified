"""DB-backed AgentSpec catalog: merge, admin publish, disable, and rollout."""

from __future__ import annotations

import asyncio
import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.catalog import AgentSpecCatalog
from agent_harness.core.errors import ConflictError
from agent_harness.core.spec import AgentSpec, AgentSpecRegistry, StoredAgentSpec
from agent_harness.core.types import TenantAgentGrant
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolRegistry


def _spec(agent_id: str, version: str = "1", *, model: str | None = None) -> AgentSpec:
    return AgentSpec(
        agent_id=agent_id,
        version=version,
        system_prompt=f"You are {agent_id} {version}.",
        tools=("calculator",),
        required_roles=("ops",),
        model=model or f"{agent_id}-model-{version}",
        temperature=0.3,
    )


class TestCatalogStorageAndMerge(unittest.IsolatedAsyncioTestCase):
    async def test_memory_catalog_storage(self) -> None:
        storage = InMemoryStorage()
        record = StoredAgentSpec(spec=_spec("ops", "1"), created_by="tester")
        saved = await storage.create_agent_spec(record)
        self.assertEqual(saved.status, "active")
        with self.assertRaises(ConflictError):
            await storage.create_agent_spec(record)

        await storage.create_agent_spec(StoredAgentSpec(spec=_spec("offs", "1")))
        disabled = await storage.set_agent_spec_status("offs", "1", "disabled")
        self.assertIsNotNone(disabled)
        self.assertEqual([item.spec.agent_id for item in await storage.list_agent_specs()], ["ops"])
        all_records = await storage.list_agent_specs(include_disabled=True)
        self.assertEqual(
            {(item.spec.agent_id, item.status) for item in all_records},
            {("ops", "active"), ("offs", "disabled")},
        )
        self.assertIsNone(await storage.set_agent_spec_status("missing", "1", "disabled"))

    async def test_catalog_merges_static_and_db(self) -> None:
        storage = InMemoryStorage()
        static = AgentSpecRegistry()
        static.register(_spec("shared", "1", model="static-model"))
        static.register(_spec("static-only", "1"))
        await storage.create_agent_spec(StoredAgentSpec(spec=_spec("ops", "1")))
        await storage.create_agent_spec(StoredAgentSpec(spec=_spec("ops", "2")))
        await storage.create_agent_spec(
            StoredAgentSpec(spec=_spec("shared", "1", model="db-shadow"))
        )
        await storage.create_agent_spec(
            StoredAgentSpec(spec=_spec("disabled", "1"), status="disabled")
        )

        registry = await AgentSpecCatalog(static, storage).load()
        self.assertEqual(registry.get("ops").version, "2")
        self.assertTrue(registry.contains("static-only", "1"))
        self.assertTrue(registry.contains("shared", "1"))
        self.assertEqual(registry.get("shared", "1").model, "static-model")
        self.assertFalse(registry.contains("disabled", "1"))

    async def test_catalog_falls_back_to_static_on_db_error(self) -> None:
        class _BrokenStorage(InMemoryStorage):
            async def list_agent_specs(self, include_disabled: bool = False):
                raise RuntimeError("catalog unavailable")

        static = AgentSpecRegistry()
        static.register(_spec("static-only", "1"))
        registry = await AgentSpecCatalog(static, _BrokenStorage()).load()
        self.assertTrue(registry.contains("static-only", "1"))


class TestAgentCatalogHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        self.registry = AgentSpecRegistry()
        self.registry.register(_spec("static-agent", "1"))
        tools = ToolRegistry()
        tools.register_many(create_default_tools())
        self.container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=self.storage,
            provider=self.provider,
            tool_registry=tools,
            agent_registry=self.registry,
        )
        self.client = TestClient(create_app(self.container))

    def publish(self, spec: AgentSpec):
        return self.client.post(
            "/v1/admin/agents",
            json={"spec": spec.to_dict()},
            headers={"X-Tenant-Id": "acme"},
        )

    def test_publish_list_and_discovery(self) -> None:
        published = self.publish(_spec("ops-copilot", "1"))
        self.assertEqual(published.status_code, 201, published.text)
        self.assertEqual(published.json()["agent"]["source"], "db")
        self.assertEqual(published.json()["agent"]["status"], "active")

        admin = self.client.get(
            "/v1/admin/agents", headers={"X-Tenant-Id": "acme"}
        ).json()
        by_id = {(item["agent_id"], item["version"]): item for item in admin["agents"]}
        self.assertEqual(by_id[("static-agent", "1")]["source"], "static")
        self.assertEqual(by_id[("ops-copilot", "1")]["source"], "db")

        discovery = self.client.get(
            "/v1/agents", headers={"X-Tenant-Id": "acme"}
        ).json()
        self.assertIn(
            ("ops-copilot", "1"),
            {(item["agent_id"], item["version"]) for item in discovery["agents"]},
        )

        duplicate = self.publish(_spec("ops-copilot", "1"))
        self.assertEqual(duplicate.status_code, 409)
        self.assertEqual(duplicate.json()["error"]["code"], "AGENT_SPEC_CONFLICT")

        static_conflict = self.publish(_spec("static-agent", "1"))
        self.assertEqual(static_conflict.status_code, 409)

    def test_invalid_publish_and_tenant_rollout(self) -> None:
        invalid = self.client.post(
            "/v1/admin/agents",
            json={"spec": {"agent_id": "bad id", "system_prompt": "x"}},
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(invalid.status_code, 400)
        for malformed in (
            {"agent_id": "type-tools", "system_prompt": "x", "tools": "calculator"},
            {"agent_id": "type-meta", "system_prompt": "x", "metadata": [1, 2]},
            {"agent_id": "type-limits", "system_prompt": "x", "limits": [1]},
        ):
            response = self.client.post(
                "/v1/admin/agents",
                json={"spec": malformed},
                headers={"X-Tenant-Id": "acme"},
            )
            self.assertEqual(response.status_code, 400, response.text)

        self.assertEqual(self.publish(_spec("ops-copilot", "1")).status_code, 201)
        self.assertEqual(self.publish(_spec("ops-copilot", "2")).status_code, 201)
        asyncio.run(
            self.storage.upsert_tenant_agent_grant(
                TenantAgentGrant(
                    tenant_id="acme", agent_id="ops-copilot", versions=("1",)
                )
            )
        )

        discovery = self.client.get(
            "/v1/agents/ops-copilot", headers={"X-Tenant-Id": "acme"}
        ).json()
        self.assertEqual([item["version"] for item in discovery["versions"]], ["1"])
        self.assertEqual(discovery["latest_version"], "1")

        denied = self.client.post(
            "/v1/sessions",
            json={"agent_id": "ops-copilot", "agent_version": "2", "user_roles": ["ops"]},
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(denied.status_code, 403)
        self.assertEqual(denied.json()["error"]["code"], "AGENT_SPEC_TENANT_DENIED")

        allowed = self.client.post(
            "/v1/sessions",
            json={"agent_id": "ops-copilot", "agent_version": "1", "user_roles": ["ops"]},
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(allowed.status_code, 201)

    def test_disable_and_enable_hide_agent(self) -> None:
        self.assertEqual(self.publish(_spec("ops-copilot", "1")).status_code, 201)
        disabled = self.client.post(
            "/v1/admin/agents/ops-copilot/1/disable",
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(disabled.status_code, 200)
        self.assertEqual(disabled.json()["agent"]["status"], "disabled")

        missing = self.client.get(
            "/v1/agents/ops-copilot", headers={"X-Tenant-Id": "acme"}
        )
        self.assertEqual(missing.status_code, 404)
        denied = self.client.post(
            "/v1/sessions",
            json={"agent_id": "ops-copilot", "user_roles": ["ops"]},
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(denied.status_code, 404)

        enabled = self.client.post(
            "/v1/admin/agents/ops-copilot/1/enable",
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(enabled.status_code, 200)
        self.assertEqual(enabled.json()["agent"]["status"], "active")
        self.assertEqual(
            self.client.get(
                "/v1/agents/ops-copilot", headers={"X-Tenant-Id": "acme"}
            ).status_code,
            200,
        )


class TestAgentCatalogAdminAuth(unittest.TestCase):
    def test_admin_role_is_required_when_auth_is_enabled(self) -> None:
        storage = InMemoryStorage()
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                api_key="secret",
                auth_required=True,
            ),
            storage=storage,
            provider=MockProvider(),
            agent_registry=AgentSpecRegistry(),
        )
        client = TestClient(create_app(container))
        headers = {
            "X-API-Key": "secret",
            "X-Tenant-Id": "acme",
            "X-User-Roles": "user",
        }
        denied = client.post(
            "/v1/admin/agents", json={"spec": _spec("ops", "1").to_dict()}, headers=headers
        )
        self.assertEqual(denied.status_code, 403)

        headers["X-User-Roles"] = "admin"
        allowed = client.post(
            "/v1/admin/agents", json={"spec": _spec("ops", "1").to_dict()}, headers=headers
        )
        self.assertEqual(allowed.status_code, 201, allowed.text)


if __name__ == "__main__":
    unittest.main()
