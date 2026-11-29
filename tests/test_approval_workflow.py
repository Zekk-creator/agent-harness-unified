"""审批流：申请人/审批人分离、过期、升级与拒绝。"""

from __future__ import annotations

import asyncio
import unittest
from datetime import datetime, timedelta, timezone

import jwt
from fastapi.testclient import TestClient
from pydantic import BaseModel

from agent_harness.config import HarnessSettings, JWTSettings
from agent_harness.core.errors import ApprovalExpiredError
from agent_harness.core.types import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
    RiskLevel,
    ToolCall,
    utc_now,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool


SECRET = "approval-test-secret"
ISSUER = "approval-test"
AUDIENCE = "approval-api"


def make_token(user: str, roles: tuple[str, ...] = ("user",)) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": user,
            "tenant_id": "acme",
            "roles": list(roles),
            "iss": ISSUER,
            "aud": AUDIENCE,
            "iat": now,
            "exp": now + timedelta(hours=1),
        },
        SECRET,
        algorithm="HS256",
    )


class Args(BaseModel):
    target: str = "x"


@tool(
    name="danger",
    args_schema=Args,
    risk_level=RiskLevel.HIGH,
    requires_approval=True,
)
async def danger(args: Args, ctx: ToolContext) -> str:
    return "executed"


class TestApprovalStorage(unittest.IsolatedAsyncioTestCase):
    async def test_expiry_and_escalation(self) -> None:
        storage = InMemoryStorage()
        now = utc_now()
        expired = await storage.create_approval(
            ApprovalRequest(
                run_id="run1",
                session_id="sess1",
                step=1,
                tool_call_id="c1",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
                expires_at=now - timedelta(seconds=1),
            )
        )
        with self.assertRaises(ApprovalExpiredError):
            await storage.decide_approval(
                expired.approval_id,
                ApprovalDecision(approved=True, reviewer="u2"),
            )
        stored = await storage.get_approval(expired.approval_id)
        self.assertEqual(stored.status, ApprovalStatus.EXPIRED)

        pending = await storage.create_approval(
            ApprovalRequest(
                run_id="run1",
                session_id="sess1",
                step=2,
                tool_call_id="c2",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
                created_at=now - timedelta(seconds=120),
                expires_at=now + timedelta(hours=1),
            )
        )
        expired_count = await storage.expire_pending_approvals(now, escalation_seconds=60)
        self.assertEqual(expired_count, 0)
        escalated = await storage.get_approval(pending.approval_id)
        self.assertIsNotNone(escalated.escalated_at)


class TestApprovalWorkflowHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        settings = HarnessSettings(
            storage_backend="memory",
            provider="mock",
            auth_required=True,
            jwt=JWTSettings(
                enabled=True,
                secret=SECRET,
                issuer=ISSUER,
                audience=AUDIENCE,
                admin_role="admin",
            ),
        )
        self.container = build_container(
            settings=settings, storage=self.storage, provider=self.provider
        )
        self.container.tool_registry.register(danger)
        self.client = TestClient(create_app(self.container))

    def _headers(self, user: str, roles: tuple[str, ...] = ("user",)) -> dict[str, str]:
        return {"Authorization": f"Bearer {make_token(user, roles)}"}

    def _paused_run(self) -> tuple[str, str]:
        session = self.client.post(
            "/v1/sessions",
            headers=self._headers("alice"),
            json={"title": "approval", "allowed_tools": ["danger"]},
        ).json()
        self.provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(id="c_danger", name="danger", arguments={"target": "x"})
                ],
                finish_reason="tool_calls",
            )
        )
        self.provider.enqueue(ModelResponse(content="done", finish_reason="stop"))
        run = self.client.post(
            "/v1/runs",
            headers=self._headers("alice"),
            json={"session_id": session["session_id"], "input": "go"},
        ).json()
        self.assertEqual(run["status"], "waiting_approval")
        approvals = self.client.get(
            "/v1/approvals",
            headers=self._headers("alice"),
            params={"run_id": run["run_id"]},
        ).json()["approvals"]
        self.assertEqual(len(approvals), 1)
        self.assertEqual(approvals[0]["requester_id"], "alice")
        return run["run_id"], approvals[0]["approval_id"]

    def test_requester_cannot_approve_own_request(self) -> None:
        run_id, _ = self._paused_run()
        self_review = self.client.post(
            f"/v1/runs/{run_id}/resume",
            headers=self._headers("alice", ("approver",)),
            json={"approved": True, "reviewer": "alice"},
        )
        self.assertEqual(self_review.status_code, 403)
        self.assertEqual(self_review.json()["error"]["code"], "APPROVAL_SELF_REVIEW")

        approved = self.client.post(
            f"/v1/runs/{run_id}/resume",
            headers=self._headers("bob", ("approver",)),
            json={"approved": True, "reviewer": "spoofed"},
        )
        self.assertEqual(approved.status_code, 200)
        self.assertEqual(approved.json()["status"], "completed")

        approvals = self.client.get(
            "/v1/approvals",
            headers=self._headers("bob", ("approver",)),
            params={"run_id": run_id},
        ).json()["approvals"]
        self.assertEqual(approvals[0]["status"], "approved")
        self.assertEqual(approvals[0]["reviewer"], "bob")

    def test_expired_approval_returns_410(self) -> None:
        run_id, approval_id = self._paused_run()
        approval = self.storage._approvals[approval_id]
        approval.expires_at = utc_now() - timedelta(seconds=1)

        listed = self.client.get(
            "/v1/approvals",
            headers=self._headers("alice"),
            params={"run_id": run_id},
        ).json()["approvals"]
        self.assertEqual(listed[0]["status"], "expired")
        expired_run = asyncio.run(self.storage.get_run(run_id))
        self.assertEqual(expired_run.status.value, "failed")
        self.assertEqual(expired_run.error_code, "APPROVAL_EXPIRED")

        decided = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers=self._headers("root", ("admin",)),
            json={"approved": True, "reviewer": "root"},
        )
        self.assertEqual(decided.status_code, 410)
        self.assertEqual(decided.json()["error"]["code"], "APPROVAL_EXPIRED")

        resumed = self.client.post(
            f"/v1/runs/{run_id}/resume",
            headers=self._headers("root", ("admin",)),
            json={"approved": True, "reviewer": "root"},
        )
        self.assertEqual(resumed.status_code, 410)


if __name__ == "__main__":
    unittest.main()
