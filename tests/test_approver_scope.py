"""approver 只能跨用户处理审批，不能读取/删除/执行别人的会话。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

import jwt
from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings, JWTSettings
from agent_harness.core.types import ToolCall
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage

SECRET = "approver-scope-test-secret-32-bytes"
ISSUER = "approver-scope"
AUDIENCE = "approver-scope-api"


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


class TestApproverScope(unittest.TestCase):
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

    def _session(self, user: str = "alice") -> dict:
        response = self.client.post(
            "/v1/sessions",
            headers=self._headers(user),
            json={"title": "private"},
        )
        self.assertEqual(response.status_code, 201, response.text)
        return response.json()

    def test_approver_cannot_read_delete_or_run_other_users_session(self) -> None:
        session = self._session("alice")
        session_id = session["session_id"]

        for path in (
            f"/v1/sessions/{session_id}",
            f"/v1/sessions/{session_id}/messages",
        ):
            denied = self.client.get(path, headers=self._headers("reviewer", ("approver",)))
            self.assertEqual(denied.status_code, 404, path)

        deleted = self.client.delete(
            f"/v1/sessions/{session_id}",
            headers=self._headers("reviewer", ("approver",)),
        )
        self.assertEqual(deleted.status_code, 404)

        run = self.client.post(
            "/v1/runs",
            headers=self._headers("reviewer", ("approver",)),
            json={"session_id": session_id, "input": "hello"},
        )
        self.assertEqual(run.status_code, 404)
        self.assertEqual(self.storage._runs, {})

        # admin 仍可跨用户读取（保留原有语义）。
        admin = self.client.get(
            f"/v1/sessions/{session_id}", headers=self._headers("root", ("admin",))
        )
        self.assertEqual(admin.status_code, 200)

    def test_approver_can_still_handle_approval_for_other_users_run(self) -> None:
        session = self._session("alice")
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
        self.provider.enqueue(ModelResponse(content="done", finish_reason="stop"))
        run = self.client.post(
            "/v1/runs",
            headers=self._headers("alice"),
            json={"session_id": session["session_id"], "input": "flush"},
        ).json()
        self.assertEqual(run["status"], "waiting_approval")

        listed = self.client.get(
            "/v1/approvals",
            headers=self._headers("reviewer", ("approver",)),
            params={"run_id": run["run_id"]},
        )
        self.assertEqual(listed.status_code, 200)
        self.assertEqual(len(listed.json()["approvals"]), 1)
        approval_id = listed.json()["approvals"][0]["approval_id"]

        decided = self.client.post(
            f"/v1/approvals/{approval_id}/decide",
            headers=self._headers("reviewer", ("approver",)),
            json={"approved": True, "reviewer": "spoofed"},
        )
        self.assertEqual(decided.status_code, 200, decided.text)
        self.assertEqual(decided.json()["reviewer"], "reviewer")

        resumed = self.client.post(
            f"/v1/runs/{run['run_id']}/resume",
            headers=self._headers("reviewer", ("approver",)),
            json={},
        )
        self.assertEqual(resumed.status_code, 200, resumed.text)
        self.assertEqual(resumed.json()["status"], "completed")


if __name__ == "__main__":
    unittest.main()
