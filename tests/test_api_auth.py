"""API Key 鉴权与 X-Tenant-Id 租户隔离回归测试。"""

from __future__ import annotations

import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.types import ToolCall, Usage
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestAPIAuthAndTenantIsolation(unittest.TestCase):
    def setUp(self) -> None:
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        settings = HarnessSettings(
            storage_backend="memory",
            provider="mock",
            api_key="test-secret",
        )
        container = build_container(
            settings=settings,
            storage=self.storage,
            provider=self.provider,
        )
        self.app = create_app(container)
        self.client = TestClient(self.app)
        self.acme = {
            "X-API-Key": "test-secret",
            "X-Tenant-Id": "acme",
            "X-User-Id": "u1",
            "X-User-Roles": "ops,admin",
        }

    def test_api_key_and_tenant_header_are_required(self) -> None:
        self.assertEqual(self.client.get("/healthz").status_code, 200)

        missing_key = self.client.get("/v1/sessions")
        self.assertEqual(missing_key.status_code, 401)

        wrong_key = self.client.get(
            "/v1/sessions",
            headers={"X-API-Key": "wrong", "X-Tenant-Id": "acme"},
        )
        self.assertEqual(wrong_key.status_code, 401)

        missing_tenant = self.client.get(
            "/v1/sessions",
            headers={"X-API-Key": "test-secret"},
        )
        self.assertEqual(missing_tenant.status_code, 400)
        self.assertEqual(missing_tenant.json()["error"]["code"], "TENANT_REQUIRED")

        ok = self.client.get("/v1/sessions", headers=self.acme)
        self.assertEqual(ok.status_code, 200)

        created = self.client.post(
            "/v1/sessions",
            headers=self.acme,
            json={
                "tenant_id": "body-tenant-should-be-overridden",
                "user_id": "body-user",
                "title": "auth-e2e",
            },
        )
        self.assertEqual(created.status_code, 201)
        session = created.json()
        self.assertEqual(session["tenant_id"], "acme")
        self.assertEqual(session["user_id"], "u1")
        self.assertEqual(session["user_roles"], ["ops", "admin"])

    def test_cross_tenant_session_and_run_access_returns_404(self) -> None:
        session = self.client.post(
            "/v1/sessions",
            headers=self.acme,
            json={"title": "tenant-acme"},
        ).json()
        session_id = session["session_id"]

        other = {**self.acme, "X-Tenant-Id": "other"}
        self.assertEqual(
            self.client.get(f"/v1/sessions/{session_id}", headers=self.acme).status_code,
            200,
        )
        self.assertEqual(
            self.client.get(f"/v1/sessions/{session_id}", headers=other).status_code,
            404,
        )

        self.provider.enqueue(
            ModelResponse(content="ok", usage=Usage(total_tokens=5), finish_reason="stop")
        )
        run = self.client.post(
            "/v1/runs",
            headers=self.acme,
            json={"session_id": session_id, "input": "hi"},
        ).json()
        run_id = run["run_id"]

        self.assertEqual(self.client.get(f"/v1/runs/{run_id}", headers=other).status_code, 404)
        self.assertEqual(
            self.client.get(f"/v1/runs/{run_id}/checkpoints", headers=other).status_code,
            404,
        )
        self.assertEqual(
            self.client.get(f"/v1/runs/{run_id}/traces", headers=other).status_code,
            404,
        )
        self.assertEqual(
            self.client.get(f"/v1/runs/{run_id}/checkpoints", headers=self.acme).status_code,
            200,
        )

    def test_cross_tenant_approval_access_is_blocked(self) -> None:
        session = self.client.post(
            "/v1/sessions",
            headers=self.acme,
            json={
                "title": "approval-tenant",
                "allowed_tools": ["execute_admin_action"],
            },
        ).json()
        session_id = session["session_id"]

        self.provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="c_admin",
                        name="execute_admin_action",
                        arguments={"target": "cache", "action": "flush"},
                    )
                ],
                finish_reason="tool_calls",
            )
        )
        run = self.client.post(
            "/v1/runs",
            headers=self.acme,
            json={"session_id": session_id, "input": "flush cache"},
        ).json()
        self.assertEqual(run["status"], "waiting_approval")
        run_id = run["run_id"]

        other = {**self.acme, "X-Tenant-Id": "other"}
        self.assertEqual(
            self.client.get("/v1/approvals", params={"run_id": run_id}, headers=other).status_code,
            404,
        )
        self.assertEqual(
            self.client.get("/v1/approvals", headers=other).json()["approvals"],
            [],
        )
        approvals = self.client.get("/v1/approvals", headers=self.acme).json()["approvals"]
        self.assertEqual(len(approvals), 1)
        approval_id = approvals[0]["approval_id"]

        self.assertEqual(
            self.client.get(f"/v1/approvals/{approval_id}/preview", headers=other).status_code,
            404,
        )
        self.assertEqual(
            self.client.post(
                f"/v1/approvals/{approval_id}/decide",
                headers=other,
                json={"approved": True, "reviewer": "mallory"},
            ).status_code,
            404,
        )
        decided = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers=self.acme,
            json={"approved": True, "reviewer": "alice"},
        )
        self.assertEqual(decided.status_code, 200)
        self.assertEqual(decided.json()["status"], "approved")


if __name__ == "__main__":
    unittest.main()
