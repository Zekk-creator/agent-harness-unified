"""HITL 取消/过期后必须补齐 tool 回复，避免会话历史永久不可用。"""

from __future__ import annotations

import unittest
from datetime import timedelta

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import Role, RunStatus, Session, ToolCall, utc_now
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolRegistry


class TestHITLHistoryRepair(unittest.IsolatedAsyncioTestCase):
    async def _paused_run(self, storage, provider):
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )
        session = await storage.create_session(
            Session(title="hitl-repair", allowed_tools=["execute_admin_action"])
        )
        provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="call_pending",
                        name="execute_admin_action",
                        arguments={"target": "x", "action": "y"},
                    )
                ],
                finish_reason="tool_calls",
            )
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        self.assertEqual(run.status, RunStatus.WAITING_APPROVAL)
        return runtime, session, run

    async def test_cancel_appends_unexecuted_tool_reply(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        runtime, session, run = await self._paused_run(storage, provider)
        await runtime.append_cancelled_pending_tools(run, reason="operator")
        run.status = RunStatus.CANCELLED
        await storage.update_run(run)

        messages = await storage.list_messages(session.session_id)
        replies = [m for m in messages if m.role == Role.TOOL]
        self.assertEqual([m.tool_call_id for m in replies], ["call_pending"])
        self.assertTrue(replies[0].metadata.get("cancelled"))
        # Both assistant tool_calls and tool reply are present.
        self.assertTrue(any(m.tool_calls for m in messages))

    async def test_expiry_fails_run_and_appends_tool_reply(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        runtime, session, run = await self._paused_run(storage, provider)
        approval = (await storage.list_approvals(run_id=run.run_id))[0]
        storage._approvals[approval.approval_id].expires_at = utc_now() - timedelta(
            seconds=1
        )

        expired = await storage.expire_pending_approvals(
            utc_now(), escalation_seconds=0
        )
        self.assertEqual(expired, 1)
        failed = await storage.get_run(run.run_id)
        self.assertEqual(failed.status, RunStatus.FAILED)
        self.assertEqual(failed.error_code, "APPROVAL_EXPIRED")
        messages = await storage.list_messages(session.session_id)
        replies = [m for m in messages if m.role == Role.TOOL]
        self.assertEqual([m.tool_call_id for m in replies], ["call_pending"])
        self.assertTrue(replies[0].metadata.get("approval_expired"))

    async def test_expired_decision_closes_run(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        _, _, run = await self._paused_run(storage, provider)
        approval = (await storage.list_approvals(run_id=run.run_id))[0]
        storage._approvals[approval.approval_id].expires_at = utc_now() - timedelta(
            seconds=1
        )
        from agent_harness.core.errors import ApprovalExpiredError
        from agent_harness.core.types import ApprovalDecision

        with self.assertRaises(ApprovalExpiredError):
            await storage.decide_approval(
                approval.approval_id,
                ApprovalDecision(approved=True, reviewer="bob"),
            )
        self.assertEqual((await storage.get_run(run.run_id)).status, RunStatus.FAILED)


class TestCancelHTTPRepairsHistory(unittest.TestCase):
    def test_cancel_paused_run_then_new_run_succeeds(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=storage,
            provider=provider,
        )
        client = TestClient(create_app(container))
        session = client.post(
            "/v1/sessions",
            json={"title": "cancel-repair", "allowed_tools": ["execute_admin_action"]},
        ).json()
        provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="call_cancel",
                        name="execute_admin_action",
                        arguments={"target": "x", "action": "y"},
                    )
                ],
                finish_reason="tool_calls",
            )
        )
        paused = client.post(
            "/v1/runs",
            json={"session_id": session["session_id"], "input": "go"},
        ).json()
        self.assertEqual(paused["status"], "waiting_approval")
        cancelled = client.post(f"/v1/runs/{paused['run_id']}/cancel")
        self.assertEqual(cancelled.status_code, 202, cancelled.text)

        messages = asyncio_run(storage.list_messages(session["session_id"]))
        self.assertTrue(
            any(
                message.role == Role.TOOL
                and message.tool_call_id == "call_cancel"
                and message.metadata.get("cancelled")
                for message in messages
            )
        )

        provider.enqueue(ModelResponse(content="ok", finish_reason="stop"))
        followup = client.post(
            "/v1/runs",
            json={"session_id": session["session_id"], "input": "continue"},
        )
        self.assertEqual(followup.status_code, 200, followup.text)
        self.assertEqual(followup.json()["status"], "completed")


def asyncio_run(coro):
    import asyncio

    return asyncio.run(coro)


if __name__ == "__main__":
    unittest.main()
