"""Run 协作式取消：引擎边界、消息配对、等待审批取消与 API 幂等。"""

from __future__ import annotations

import unittest

from pydantic import BaseModel
from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import (
    ApprovalStatus,
    RiskLevel,
    RunStatus,
    Session,
    ToolCall,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool
from agent_harness.tools.registry import ToolRegistry


class Args(BaseModel):
    target: str = "x"


class TestRunCancellationEngine(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_during_tool_batch_stops_remaining_and_pairs_messages(self) -> None:
        storage = InMemoryStorage()
        executed: list[str] = []

        @tool(name="first", args_schema=Args)
        async def first(args: Args, ctx: ToolContext) -> str:
            executed.append("first")
            await storage.request_run_cancel(ctx.run_id)
            return "first-done"

        @tool(name="second", args_schema=Args)
        async def second(args: Args, ctx: ToolContext) -> str:
            executed.append("second")
            return "second-done"

        registry = ToolRegistry()
        registry.register(first)
        registry.register(second)
        session = await storage.create_session(
            Session(title="cancel", allowed_tools=["first", "second"])
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="c1", name="first", arguments={"target": "x"}),
                        ToolCall(id="c2", name="second", arguments={"target": "x"}),
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="unused", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(provider=provider, storage=storage, tool_registry=registry)

        events = []
        async for event in runtime.stream_run(
            session_id=session.session_id, user_input="run both"
        ):
            events.append(event)

        run = await storage.get_run(events[0].run_id)
        self.assertIsNotNone(run)
        self.assertEqual(run.status, RunStatus.CANCELLED)
        self.assertTrue(run.cancel_requested)
        self.assertIsNotNone(run.cancelled_at)
        self.assertEqual(run.error_code, "RUN_CANCELLED")
        self.assertEqual(executed, ["first"])
        self.assertIn("run.cancelled", [event.event for event in events])

        messages = await storage.list_messages(session.session_id)
        tool_messages = {
            message.tool_call_id: message
            for message in messages
            if message.role.value == "tool"
        }
        self.assertEqual(tool_messages["c1"].content, "first-done")
        self.assertIn("用户取消", tool_messages["c2"].content)


class TestRunCancellationAPI(unittest.TestCase):
    def _container(self):
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        container = build_container(
            settings=HarnessSettings(storage_backend="memory", provider="mock"),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))

    def test_cancel_waiting_approval_cancels_approvals_and_blocks_resume(self) -> None:
        self._container()

        @tool(
            name="danger",
            args_schema=Args,
            risk_level=RiskLevel.HIGH,
            requires_approval=True,
        )
        async def danger(args: Args, ctx: ToolContext) -> str:
            return "executed"

        self.client.app.state.container.tool_registry.register(danger)
        session = self.client.post(
            "/v1/sessions",
            json={"title": "cancel-approval", "allowed_tools": ["danger"]},
        ).json()
        self.provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(id="c_danger", name="danger", arguments={"target": "x"})
                ],
                finish_reason="tool_calls",
            )
        )
        run = self.client.post(
            "/v1/runs", json={"session_id": session["session_id"], "input": "go"}
        ).json()
        self.assertEqual(run["status"], "waiting_approval")
        run_id = run["run_id"]

        cancelled = self.client.post(f"/v1/runs/{run_id}/cancel")
        self.assertEqual(cancelled.status_code, 202)
        self.assertEqual(cancelled.json()["status"], "cancelled")

        approvals = self.client.get(
            "/v1/approvals", params={"run_id": run_id}
        ).json()["approvals"]
        self.assertEqual(len(approvals), 1)
        self.assertEqual(approvals[0]["status"], ApprovalStatus.CANCELLED.value)

        resumed = self.client.post(
            f"/v1/runs/{run_id}/resume",
            json={"approved": True, "reviewer": "alice"},
        )
        self.assertEqual(resumed.status_code, 400)
        self.assertEqual(resumed.json()["error"]["code"], "RUN_CANCELLED")

        again = self.client.post(f"/v1/runs/{run_id}/cancel")
        self.assertEqual(again.status_code, 409)

    def test_cancel_terminal_run_returns_conflict(self) -> None:
        self._container()
        session = self.client.post(
            "/v1/sessions", json={"title": "cancel-terminal"}
        ).json()
        self.provider.enqueue(
            ModelResponse(content="done", finish_reason="stop")
        )
        run = self.client.post(
            "/v1/runs", json={"session_id": session["session_id"], "input": "hi"}
        ).json()
        self.assertEqual(run["status"], "completed")
        conflict = self.client.post(f"/v1/runs/{run['run_id']}/cancel")
        self.assertEqual(conflict.status_code, 409)


if __name__ == "__main__":
    unittest.main()
