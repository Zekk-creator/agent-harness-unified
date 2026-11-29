"""JWT 角色撤销后，已创建会话不能继续以旧角色执行。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

import jwt
from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings, JWTSettings
from agent_harness.core.spec import AgentLimits, AgentSpec, AgentSpecRegistry
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolRegistry

SECRET = "role-revocation-test-secret-32-bytes"
ISSUER = "role-revocation"
AUDIENCE = "role-revocation-api"


def token(roles: tuple[str, ...]) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": "alice",
            "tenant_id": "acme",
            "roles": list(roles),
            "iss": ISSUER,
            "aud": AUDIENCE,
            "exp": now + timedelta(hours=1),
        },
        SECRET,
        algorithm="HS256",
    )


SPEC = AgentSpec(
    agent_id="ops-copilot",
    version="1",
    system_prompt="You are an operations assistant.",
    tools=("calculator",),
    required_roles=("ops",),
    limits=AgentLimits(max_steps=3),
)


class TestRoleRevocation(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        registry = AgentSpecRegistry()
        registry.register(SPEC)
        tools = ToolRegistry()
        tools.register_many(create_default_tools())
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                auth_required=True,
                jwt=JWTSettings(
                    enabled=True,
                    secret=SECRET,
                    algorithm="HS256",
                    issuer=ISSUER,
                    audience=AUDIENCE,
                ),
            ),
            storage=self.storage,
            provider=self.provider,
            tool_registry=tools,
            agent_registry=registry,
        )
        self.client = TestClient(create_app(container))

    def _headers(self, roles: tuple[str, ...]) -> dict[str, str]:
        return {"Authorization": f"Bearer {token(roles)}"}

    def _session(self) -> dict:
        response = self.client.post(
            "/v1/sessions",
            headers=self._headers(("ops",)),
            json={"agent_id": "ops-copilot", "agent_version": "1"},
        )
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()

    def test_revoked_role_cannot_start_new_run(self) -> None:
        session = self._session()
        denied = self.client.post(
            "/v1/runs",
            headers=self._headers(("user",)),
            json={"session_id": session["session_id"], "input": "hello"},
        )
        self.assertEqual(denied.status_code, 403, denied.text)
        self.assertEqual(denied.json()["error"]["code"], "AGENT_SPEC_ROLE_DENIED")
        self.assertEqual(self.storage._runs, {})

    def test_original_role_still_works(self) -> None:
        session = self._session()
        allowed = self.client.post(
            "/v1/runs",
            headers=self._headers(("ops",)),
            json={"session_id": session["session_id"], "input": "hello"},
        )
        self.assertEqual(allowed.status_code, 200, allowed.text)
        self.assertEqual(allowed.json()["status"], "completed")

    def test_async_run_snapshots_intersected_roles(self) -> None:
        session = self._session()
        queued = self.client.post(
            "/v1/runs/async",
            headers=self._headers(("ops",)),
            json={"session_id": session["session_id"], "input": "hello"},
        )
        self.assertEqual(queued.status_code, 202, queued.text)
        run = self.storage._runs[queued.json()["run_id"]]
        self.assertEqual(run.tool_roles, ("ops",))


if __name__ == "__main__":
    unittest.main()
