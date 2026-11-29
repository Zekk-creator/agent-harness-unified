"""API Key 场景用服务端 key_id 做四眼校验，不能靠伪造 reviewer 标签自批。"""

from __future__ import annotations

import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.api_keys import hash_api_key
from agent_harness.core.types import ApiKey, RiskLevel, ToolCall
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool


@tool(name="danger", risk_level=RiskLevel.HIGH, requires_approval=True)
async def danger(ctx: ToolContext) -> str:
    return "executed"


class TestAPIKeySelfReview(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        self.container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                auth_required=True,
            ),
            storage=self.storage,
            provider=self.provider,
        )
        self.container.tool_registry.register(danger)
        self.client = TestClient(create_app(self.container))

    def _make_key(self, key_id: str, raw: str, roles: tuple[str, ...]) -> None:
        import asyncio

        asyncio.run(
            self.storage.create_api_key(
                ApiKey(
                    key_id=key_id,
                    tenant_id="acme",
                    name=key_id,
                    key_hash=hash_api_key(raw),
                    roles=roles,
                )
            )
        )

    def _headers(self, raw: str, user: str = "alice") -> dict[str, str]:
        return {
            "X-API-Key": raw,
            "X-Tenant-Id": "acme",
            "X-User-Id": user,
        }

    def test_same_key_cannot_self_approve_even_with_fake_reviewer(self) -> None:
        self._make_key("key-requester", "raw-requester", ("user", "approver", "admin"))
        self._make_key("key-reviewer", "raw-reviewer", ("user", "approver"))
        session = self.client.post(
            "/v1/sessions",
            headers=self._headers("raw-requester"),
            json={"title": "api-key-approval", "allowed_tools": ["danger"]},
        ).json()
        self.provider.enqueue(
            ModelResponse(
                tool_calls=[ToolCall(id="c_danger", name="danger", arguments={})],
                finish_reason="tool_calls",
            )
        )
        self.provider.enqueue(ModelResponse(content="done", finish_reason="stop"))
        run = self.client.post(
            "/v1/runs",
            headers=self._headers("raw-requester"),
            json={"session_id": session["session_id"], "input": "go"},
        ).json()
        self.assertEqual(run["status"], "waiting_approval")
        approval = self.client.get(
            "/v1/approvals",
            headers=self._headers("raw-requester"),
            params={"run_id": run["run_id"]},
        ).json()["approvals"][0]
        self.assertEqual(approval["requester_id"], "alice")
        self.assertEqual(approval["requester_subject"], "key:key-requester")

        self_review = self.client.post(
            f"/v1/runs/{run['run_id']}/resume",
            headers=self._headers("raw-requester"),
            json={"approved": True, "reviewer": "bob"},
        )
        self.assertEqual(self_review.status_code, 403, self_review.text)
        self.assertEqual(
            self_review.json()["error"]["code"], "APPROVAL_SELF_REVIEW"
        )

        other = self.client.post(
            f"/v1/runs/{run['run_id']}/resume",
            headers=self._headers("raw-reviewer", user="bob"),
            json={"approved": True, "reviewer": "bob"},
        )
        self.assertEqual(other.status_code, 200, other.text)
        self.assertEqual(other.json()["status"], "completed")


if __name__ == "__main__":
    unittest.main()
