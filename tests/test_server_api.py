"""End-to-end FastAPI HTTP & SSE API tests."""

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


class TestFastAPIServer(unittest.TestCase):
    def setUp(self) -> None:
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        container = build_container(
            settings=HarnessSettings(storage_backend="memory", provider="mock"),
            storage=self.storage,
            provider=self.provider,
        )
        self.app = create_app(container)
        self.client = TestClient(self.app)

    def test_health_ready_and_tools_endpoints(self) -> None:
        self.assertEqual(self.client.get("/healthz").json(), {"status": "ok"})
        ready = self.client.get("/readyz")
        self.assertEqual(ready.status_code, 200)
        self.assertEqual(ready.json()["status"], "ready")

        tools_resp = self.client.get("/v1/tools")
        self.assertEqual(tools_resp.status_code, 200)
        names = {t["name"] for t in tools_resp.json()["tools"]}
        self.assertIn("calculator", names)
        self.assertIn("execute_admin_action", names)

    def test_session_run_sse_and_hitl_resume_flow(self) -> None:
        # 1. Create session
        sess_resp = self.client.post(
            "/v1/sessions",
            json={
                "tenant_id": "t1",
                "user_id": "u1",
                "title": "API E2E",
                "allowed_tools": ["calculator", "execute_admin_action"],
                "user_roles": ["ops"],
            },
        )
        self.assertEqual(sess_resp.status_code, 201)
        self.assertEqual(sess_resp.headers.get("cache-control"), "no-store")
        session = sess_resp.json()
        self.assertEqual(session["allowed_tools"], ["calculator", "execute_admin_action"])
        self.assertEqual(session["user_roles"], ["ops"])
        self.assertNotIn("pii_vault", session)
        session_id = session["session_id"]

        # 2. Stream a normal run via SSE
        self.provider.enqueue(
            ModelResponse(
                content="Hello from SSE!",
                usage=Usage(prompt_tokens=5, completion_tokens=5, total_tokens=10),
            )
        )
        sse_resp = self.client.post(
            "/v1/runs/stream",
            json={"session_id": session_id, "input": "Say hello"},
        )
        self.assertEqual(sse_resp.status_code, 200)
        self.assertIn("event: run.started", sse_resp.text)
        self.assertIn("event: token.delta", sse_resp.text)
        self.assertIn("event: run.completed", sse_resp.text)
        self.assertEqual(sse_resp.headers.get("cache-control"), "no-cache")
        self.assertEqual(sse_resp.headers.get("x-accel-buffering"), "no")

        # 3. Trigger HITL approval pause & resume via API
        self.provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="tc_api_1",
                        name="execute_admin_action",
                        arguments={"target": "cache-cluster", "action": "flush"},
                    )
                ],
                finish_reason="tool_calls",
            )
        )
        self.provider.enqueue(
            ModelResponse(content="Cache cluster flushed.", finish_reason="stop")
        )

        run_resp = self.client.post(
            "/v1/runs",
            json={"session_id": session_id, "input": "Flush cache-cluster"},
        )
        self.assertEqual(run_resp.status_code, 200)
        run_data = run_resp.json()
        self.assertEqual(run_data["status"], "waiting_approval")
        run_id = run_data["run_id"]

        apprs = self.client.get(f"/v1/approvals?run_id={run_id}").json()["approvals"]
        self.assertEqual(len(apprs), 1)
        self.assertEqual(apprs[0]["status"], "pending")
        preview = self.client.get(f"/v1/approvals/{apprs[0]['approval_id']}/preview")
        self.assertEqual(preview.status_code, 200)
        self.assertEqual(preview.json()["arguments"], apprs[0]["arguments"])

        resume_resp = self.client.post(
            f"/v1/runs/{run_id}/resume",
            json={"approved": True, "reviewer": "ops-lead", "comment": "Approved"},
        )
        self.assertEqual(resume_resp.status_code, 200)
        self.assertEqual(resume_resp.json()["status"], "completed")
        self.assertEqual(resume_resp.json()["final_output"], "Cache cluster flushed.")

        # 4. Verify traces and checkpoints endpoints
        traces = self.client.get(f"/v1/runs/{run_id}/traces").json()["spans"]
        self.assertGreaterEqual(len(traces), 3)
        ckpts = self.client.get(f"/v1/runs/{run_id}/checkpoints").json()["checkpoints"]
        self.assertGreaterEqual(len(ckpts), 2)


if __name__ == "__main__":
    unittest.main()
