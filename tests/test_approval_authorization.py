"""审批授权：跨 run 的 approval_id 必须被拒绝，审批需要审批角色且禁止自审。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import unittest

import jwt
from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings, JWTSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.errors import NotFoundError
from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.types import (
    ApiKey,
    ApprovalDecision,
    ApprovalStatus,
    ToolCall,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry

SECRET = "approval-authz-test-secret-32-bytes"
ISSUER = "approval-authz"
AUDIENCE = "approval-authz-api"


def make_token(user: str, roles: tuple[str, ...] = ("user",)) -> str:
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


def _danger_call() -> ModelResponse:
    return ModelResponse(
        tool_calls=[
            ToolCall(
                id="c_admin",
                name="execute_admin_action",
                arguments={"target": "cache", "action": "flush"},
            )
        ],
        finish_reason="tool_calls",
    )


class TestApprovalAuthorizationJWT(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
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
                    admin_role="admin",
                ),
            ),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))

    def _headers(self, user: str, roles: tuple[str, ...] = ("user",)) -> dict[str, str]:
        return {"Authorization": f"Bearer {make_token(user, roles)}"}

    def _paused_run(self, user: str = "alice") -> tuple[str, str]:
        session = self.client.post(
            "/v1/sessions",
            headers=self._headers(user),
            json={"title": "pending", "allowed_tools": ["execute_admin_action"]},
        ).json()
        self.provider.enqueue(_danger_call())
        run = self.client.post(
            "/v1/runs",
            headers=self._headers(user),
            json={"session_id": session["session_id"], "input": "go"},
        ).json()
        self.assertEqual(run["status"], "waiting_approval")
        approvals = self.client.get(
            "/v1/approvals",
            headers=self._headers(user),
            params={"run_id": run["run_id"]},
        ).json()["approvals"]
        self.assertEqual(len(approvals), 1)
        return run["run_id"], approvals[0]["approval_id"]

    def test_resume_rejects_approval_from_another_run(self) -> None:
        run_a, _ = self._paused_run()
        run_b, approval_b = self._paused_run()

        response = self.client.post(
            f"/v1/runs/{run_a}/resume",
            headers=self._headers("alice"),
            json={"approved": True, "approval_id": approval_b},
        )
        self.assertEqual(response.status_code, 404)
        self.assertEqual(
            self.storage._approvals[approval_b].status, ApprovalStatus.PENDING
        )
        self.assertEqual(
            self.storage._runs[run_b].status.value, "waiting_approval"
        )

    def test_owner_cannot_decide_own_approval_without_approver_role(self) -> None:
        run_id, approval_id = self._paused_run()
        decided = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers=self._headers("alice"),
            json={"approved": True, "reviewer": "alice"},
        )
        self.assertEqual(decided.status_code, 403)
        self.assertEqual(decided.json()["error"]["code"], "APPROVAL_FORBIDDEN")

        resumed = self.client.post(
            f"/v1/runs/{run_id}/resume",
            headers=self._headers("alice"),
            json={"approved": True, "reviewer": "alice"},
        )
        self.assertEqual(resumed.status_code, 403)
        self.assertEqual(resumed.json()["error"]["code"], "APPROVAL_FORBIDDEN")


class TestApprovalAuthorizationAPIKey(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        self.user_key = generate_api_key("acme")
        self.approver_key = generate_api_key("acme")
        self.tenant_admin_key = generate_api_key("acme")
        asyncio.run(
            self.storage.create_api_key(
                ApiKey(
                    tenant_id="acme",
                    name="user-key",
                    key_hash=hash_api_key(self.user_key),
                    roles=("user",),
                )
            )
        )
        asyncio.run(
            self.storage.create_api_key(
                ApiKey(
                    tenant_id="acme",
                    name="approver-key",
                    key_hash=hash_api_key(self.approver_key),
                    roles=("approver",),
                )
            )
        )
        asyncio.run(
            self.storage.create_api_key(
                ApiKey(
                    tenant_id="acme",
                    name="tenant-admin-key",
                    key_hash=hash_api_key(self.tenant_admin_key),
                    roles=("admin",),
                )
            )
        )
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                auth_required=True,
            ),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))

    def _paused_run(self) -> str:
        session = self.client.post(
            "/v1/sessions",
            headers={"X-API-Key": self.user_key, "X-User-Id": "u1"},
            json={"title": "pending", "allowed_tools": ["execute_admin_action"]},
        ).json()
        self.provider.enqueue(_danger_call())
        run = self.client.post(
            "/v1/runs",
            headers={"X-API-Key": self.user_key, "X-User-Id": "u1"},
            json={"session_id": session["session_id"], "input": "go"},
        ).json()
        self.assertEqual(run["status"], "waiting_approval")
        approvals = self.client.get(
            "/v1/approvals",
            headers={"X-API-Key": self.user_key, "X-User-Id": "u1"},
            params={"run_id": run["run_id"]},
        ).json()["approvals"]
        return approvals[0]["approval_id"]

    def test_api_key_without_approver_role_cannot_decide(self) -> None:
        approval_id = self._paused_run()
        denied = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers={"X-API-Key": self.user_key, "X-User-Id": "u1"},
            json={"approved": True, "reviewer": "not-u1"},
        )
        self.assertEqual(denied.status_code, 403)
        self.assertEqual(denied.json()["error"]["code"], "APPROVAL_FORBIDDEN")

        allowed = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers={"X-API-Key": self.approver_key},
            json={"approved": True, "reviewer": "bob"},
        )
        self.assertEqual(allowed.status_code, 200, allowed.text)
        self.assertEqual(allowed.json()["reviewer"], "bob")

    def test_different_api_key_can_approve_even_with_matching_label(self) -> None:
        approval_id = self._paused_run()
        allowed = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers={"X-API-Key": self.approver_key},
            json={"approved": True, "reviewer": "u1"},
        )
        self.assertEqual(allowed.status_code, 200, allowed.text)
        self.assertEqual(allowed.json()["reviewer"], "u1")

    def test_tenant_admin_key_cannot_self_review(self) -> None:
        headers = {"X-API-Key": self.tenant_admin_key, "X-User-Id": "tenant-admin"}
        session = self.client.post(
            "/v1/sessions",
            headers=headers,
            json={"title": "admin-self", "allowed_tools": ["execute_admin_action"]},
        ).json()
        self.provider.enqueue(_danger_call())
        run = self.client.post(
            "/v1/runs",
            headers=headers,
            json={"session_id": session["session_id"], "input": "go"},
        ).json()
        approval_id = self.client.get(
            "/v1/approvals", headers=headers, params={"run_id": run["run_id"]}
        ).json()["approvals"][0]["approval_id"]

        denied = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers=headers,
            json={"approved": True, "reviewer": "tenant-admin"},
        )
        self.assertEqual(denied.status_code, 403)
        self.assertEqual(denied.json()["error"]["code"], "APPROVAL_SELF_REVIEW")


class TestEngineApprovalBinding(unittest.IsolatedAsyncioTestCase):
    async def test_engine_rejects_approval_from_another_run(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        from agent_harness.tools.builtins import create_default_tools
        from agent_harness.core.types import Session

        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )

        async def pause() -> tuple[str, str]:
            session = await storage.create_session(
                Session(title="engine-binding", allowed_tools=["execute_admin_action"])
            )
            provider.enqueue(_danger_call())
            run = await runtime.run_and_return(
                session_id=session.session_id, user_input="go"
            )
            approval = (await storage.list_approvals(run_id=run.run_id))[0]
            return run.run_id, approval.approval_id

        run_a, _ = await pause()
        run_b, approval_b = await pause()

        with self.assertRaises(NotFoundError):
            await runtime.resume_run(
                run_id=run_a,
                approval_id=approval_b,
                decision=ApprovalDecision(approved=True, reviewer="bob"),
            )
        self.assertEqual(
            (await storage.get_approval(approval_b)).status, ApprovalStatus.PENDING
        )
        self.assertEqual((await storage.get_run(run_b)).status.value, "waiting_approval")


if __name__ == "__main__":
    unittest.main()
