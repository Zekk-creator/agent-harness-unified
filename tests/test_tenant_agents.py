"""Tenant-level Agent allowlist: policy, storage, discovery, session checks."""

from __future__ import annotations

import asyncio
import copy
import unittest
from unittest.mock import patch

from click.testing import CliRunner
from fastapi.testclient import TestClient

from agent_harness.cli import cli
from agent_harness.config import HarnessSettings
from agent_harness.core.spec import AgentSpec, AgentSpecRegistry, TenantAgentPolicy
from agent_harness.core.types import TenantAgentGrant
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolRegistry


def _spec(agent_id: str, version: str = "1") -> AgentSpec:
    return AgentSpec(
        agent_id=agent_id,
        version=version,
        system_prompt=f"You are {agent_id}.",
        tools=("calculator",),
        required_roles=("ops",),
        model=f"{agent_id}-model",
        temperature=0.3,
    )


class TestTenantAgentPolicy(unittest.TestCase):
    def test_no_grants_means_allow_all(self) -> None:
        policy = TenantAgentPolicy()
        self.assertFalse(policy.active)
        self.assertTrue(policy.is_allowed("anything", "9"))
        self.assertEqual(policy.visible_versions("anything", ["1", "2"]), ["1", "2"])

    def test_versions_and_disabled_rows(self) -> None:
        policy = TenantAgentPolicy.from_grants(
            [
                TenantAgentGrant(tenant_id="t", agent_id="a", versions=("1",)),
                TenantAgentGrant(tenant_id="t", agent_id="b"),
                TenantAgentGrant(tenant_id="t", agent_id="c", enabled=False),
            ]
        )
        self.assertTrue(policy.active)
        self.assertTrue(policy.is_allowed("a", "1"))
        self.assertFalse(policy.is_allowed("a", "2"))
        self.assertTrue(policy.is_allowed("b", "99"))
        self.assertFalse(policy.is_allowed("c", "1"))
        self.assertFalse(policy.is_allowed("missing", "1"))
        self.assertEqual(policy.visible_versions("a", ["1", "2"]), ["1"])
        self.assertEqual(policy.visible_versions("c", ["1"]), [])


class TestTenantAgentGrantStorage(unittest.IsolatedAsyncioTestCase):
    async def test_upsert_list_and_delete(self) -> None:
        storage = InMemoryStorage()
        first = await storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="acme", agent_id="a", versions=("1",))
        )
        await storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="acme", agent_id="b")
        )
        await storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="globex", agent_id="a")
        )
        updated = await storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="acme", agent_id="a", versions=("1", "2"))
        )
        self.assertEqual(updated.created_at, first.created_at)
        self.assertEqual(updated.versions, ("1", "2"))

        grants = await storage.list_tenant_agent_grants("acme")
        self.assertEqual([g.agent_id for g in grants], ["a", "b"])
        self.assertEqual(await storage.delete_tenant_agent_grants("acme", "a"), 1)
        self.assertEqual(
            [g.agent_id for g in await storage.list_tenant_agent_grants("acme")], ["b"]
        )
        self.assertEqual(await storage.delete_tenant_agent_grants("acme"), 1)
        self.assertEqual(await storage.list_tenant_agent_grants("acme"), [])


class _FakePolicyStorage:
    grants: dict[tuple[str, str], TenantAgentGrant] = {}

    def __init__(self, **_kwargs: object) -> None:
        pass

    async def initialize(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def upsert_tenant_agent_grant(
        self, grant: TenantAgentGrant
    ) -> TenantAgentGrant:
        self.grants[(grant.tenant_id, grant.agent_id)] = copy.deepcopy(grant)
        return grant

    async def list_tenant_agent_grants(self, tenant_id: str) -> list[TenantAgentGrant]:
        return [
            copy.deepcopy(grant)
            for (grant_tenant, _), grant in sorted(self.grants.items())
            if grant_tenant == tenant_id
        ]

    async def delete_tenant_agent_grants(
        self, tenant_id: str, agent_id: str | None = None
    ) -> int:
        victims = [
            key
            for key in self.grants
            if key[0] == tenant_id and (agent_id is None or key[1] == agent_id)
        ]
        for key in victims:
            self.grants.pop(key, None)
        return len(victims)


class TestAgentPolicyCLI(unittest.TestCase):
    def test_set_show_clear(self) -> None:
        _FakePolicyStorage.grants = {}
        runner = CliRunner()
        with patch("agent_harness.cli.PostgresStorage", _FakePolicyStorage):
            saved = runner.invoke(
                cli,
                [
                    "set-agent-policy",
                    "--tenant",
                    "acme",
                    "--agent",
                    "ops-copilot",
                    "--version",
                    "1",
                ],
            )
            self.assertEqual(saved.exit_code, 0, saved.output)
            self.assertIn("ops-copilot", saved.output)

            shown = runner.invoke(cli, ["show-agent-policy", "--tenant", "acme"])
            self.assertEqual(shown.exit_code, 0, shown.output)
            self.assertIn("ops-copilot", shown.output)
            self.assertIn("1", shown.output)

            cleared = runner.invoke(cli, ["clear-agent-policy", "--tenant", "acme"])
            self.assertEqual(cleared.exit_code, 0, cleared.output)
            self.assertIn("Removed 1", cleared.output)
        self.assertEqual(_FakePolicyStorage.grants, {})


class TestTenantAgentHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        self.registry = AgentSpecRegistry()
        self.registry.register(_spec("ops-copilot", "1"))
        self.registry.register(_spec("ops-copilot", "2"))
        self.registry.register(_spec("other-agent", "1"))
        self.registry.register(_spec("open-agent", "1"))
        asyncio.run(
            self.storage.upsert_tenant_agent_grant(
                TenantAgentGrant(tenant_id="acme", agent_id="ops-copilot", versions=("1",))
            )
        )
        asyncio.run(
            self.storage.upsert_tenant_agent_grant(
                TenantAgentGrant(tenant_id="globex", agent_id="other-agent")
            )
        )
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=self.storage,
            provider=self.provider,
            tool_registry=self._tools(),
            agent_registry=self.registry,
        )
        self.client = TestClient(create_app(container))

    @staticmethod
    def _tools() -> ToolRegistry:
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        return registry

    def test_discovery_is_filtered_by_tenant(self) -> None:
        acme = self.client.get("/v1/agents", headers={"X-Tenant-Id": "acme"}).json()
        self.assertEqual(
            [(a["agent_id"], a["version"], a["latest"]) for a in acme["agents"]],
            [("ops-copilot", "1", True)],
        )

        globex = self.client.get("/v1/agents", headers={"X-Tenant-Id": "globex"}).json()
        self.assertEqual([a["agent_id"] for a in globex["agents"]], ["other-agent"])

        no_policy = self.client.get("/v1/agents", headers={"X-Tenant-Id": "initech"})
        self.assertEqual(len(no_policy.json()["agents"]), 4)

        detail = self.client.get(
            "/v1/agents/ops-copilot", headers={"X-Tenant-Id": "acme"}
        ).json()
        self.assertEqual(detail["latest_version"], "1")
        self.assertEqual([v["version"] for v in detail["versions"]], ["1"])

        denied_version = self.client.get(
            "/v1/agents/ops-copilot",
            params={"version": "2"},
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(denied_version.status_code, 404)

        denied_agent = self.client.get(
            "/v1/agents/other-agent", headers={"X-Tenant-Id": "acme"}
        )
        self.assertEqual(denied_agent.status_code, 404)

    def test_session_creation_enforces_allowlist(self) -> None:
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
        self.assertEqual(allowed.json()["agent_version"], "1")

        no_policy = self.client.post(
            "/v1/sessions",
            json={"agent_id": "open-agent", "user_roles": ["ops"]},
            headers={"X-Tenant-Id": "initech"},
        )
        self.assertEqual(no_policy.status_code, 201)

    def test_default_session_version_uses_latest_tenant_visible_version(self) -> None:
        visible = self.client.post(
            "/v1/sessions",
            json={"agent_id": "ops-copilot", "user_roles": ["ops"]},
            headers={"X-Tenant-Id": "acme"},
        )
        self.assertEqual(visible.status_code, 201, visible.text)
        self.assertEqual(visible.json()["agent_version"], "1")

        denied = self.client.post(
            "/v1/sessions",
            json={"agent_id": "ops-copilot", "user_roles": ["ops"]},
            headers={"X-Tenant-Id": "globex"},
        )
        self.assertEqual(denied.status_code, 403)
        self.assertEqual(denied.json()["error"]["code"], "AGENT_SPEC_TENANT_DENIED")

    def test_session_agent_snapshot_endpoint(self) -> None:
        created = self.client.post(
            "/v1/sessions",
            json={"agent_id": "ops-copilot", "agent_version": "1", "user_roles": ["ops"]},
            headers={"X-Tenant-Id": "acme"},
        ).json()
        snapshot = self.client.get(
            f"/v1/sessions/{created['session_id']}/agent",
            headers={"X-Tenant-Id": "acme"},
        ).json()
        self.assertEqual(snapshot["agent"]["agent_id"], "ops-copilot")
        self.assertEqual(snapshot["agent"]["agent_version"], "1")
        self.assertEqual(
            snapshot["agent"]["agent_spec_hash"], created["agent_spec_hash"]
        )
        self.assertEqual(snapshot["agent"]["spec"]["model"], "ops-copilot-model")
        self.assertEqual(snapshot["agent"]["resolved"]["allowed_tools"], ["calculator"])

        legacy = self.client.post(
            "/v1/sessions", json={"title": "legacy"}, headers={"X-Tenant-Id": "acme"}
        ).json()
        legacy_snapshot = self.client.get(
            f"/v1/sessions/{legacy['session_id']}/agent",
            headers={"X-Tenant-Id": "acme"},
        ).json()
        self.assertIsNone(legacy_snapshot["agent"])


if __name__ == "__main__":
    unittest.main()
