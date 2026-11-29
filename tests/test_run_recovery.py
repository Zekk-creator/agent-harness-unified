"""中断工具批次的恢复：持久化 pending batch + 从消息历史重建。"""

from __future__ import annotations

import unittest

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import (
    Message,
    RiskLevel,
    Role,
    RunState,
    RunStatus,
    Session,
    ToolCall,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import tool
from agent_harness.tools.registry import ToolRegistry


class TestToolBatchRecovery(unittest.IsolatedAsyncioTestCase):
    async def test_incomplete_batch_is_reconstructed_from_history(self) -> None:
        executed: list[str] = []

        @tool(name="first", risk_level=RiskLevel.LOW)
        async def first() -> str:
            executed.append("first")
            return "first done"

        @tool(name="second", risk_level=RiskLevel.LOW)
        async def second() -> str:
            executed.append("second")
            return "second done"

        registry = ToolRegistry()
        registry.register(first)
        registry.register(second)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="recover", allowed_tools=["first", "second"])
        )
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        await storage.append_message(
            session.session_id,
            Message(role=Role.USER, content="do both"),
            run_id=run.run_id,
        )
        await storage.append_message(
            session.session_id,
            Message(
                role=Role.ASSISTANT,
                content="",
                tool_calls=[
                    ToolCall(id="c1", name="first", arguments={}),
                    ToolCall(id="c2", name="second", arguments={}),
                ],
            ),
            run_id=run.run_id,
        )
        # Simulate a crash after the first tool response was written.
        await storage.append_message(
            session.session_id,
            Message(
                role=Role.TOOL,
                name="first",
                tool_call_id="c1",
                content="first done",
            ),
            run_id=run.run_id,
        )

        provider = MockProvider(
            responses=[ModelResponse(content="recovered", finish_reason="stop")]
        )
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )
        async for _event in runtime.stream_existing_run(run_id=run.run_id):
            pass

        loaded = await storage.get_run(run.run_id)
        self.assertEqual(loaded.status, RunStatus.COMPLETED)
        self.assertEqual(executed, ["second"])
        self.assertEqual(loaded.final_output, "recovered")

    async def test_pending_batch_is_persisted_before_execution(self) -> None:
        seen: dict[str, list[str]] = {}

        @tool(name="probe", risk_level=RiskLevel.LOW)
        async def probe() -> str:
            return "probe done"

        @tool(name="peek", risk_level=RiskLevel.LOW)
        async def peek() -> str:
            return "peek done"

        registry = ToolRegistry()
        registry.register(probe)
        registry.register(peek)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="persist-batch", allowed_tools=["probe", "peek"])
        )
        runtime = AgentRuntime(
            provider=MockProvider(
                responses=[
                    ModelResponse(
                        tool_calls=[
                            ToolCall(id="c_probe", name="probe", arguments={}),
                            ToolCall(id="c_peek", name="peek", arguments={}),
                        ],
                        finish_reason="tool_calls",
                    ),
                    ModelResponse(content="done", finish_reason="stop"),
                ]
            ),
            storage=storage,
            tool_registry=registry,
        )
        # The first tool is executed before the second; inspect the DB while
        # the batch is still in progress via an inline hook in probe.
        original_probe = probe.handler

        async def inspecting_probe():
            current = await storage.get_run(run_id_holder["id"])
            seen["pending"] = [call.id for call in current.pending_tool_calls]
            return await original_probe()

        probe.handler = inspecting_probe

        run_id_holder: dict[str, str] = {}
        # Start the run and capture its id before the batch reaches probe.
        stream = runtime.stream_run(session_id=session.session_id, user_input="go")
        while True:
            event = await stream.__anext__()
            if event.event == "run.started":
                run_id_holder["id"] = event.run_id
            if event.event == "run.completed":
                break
        self.assertEqual(seen["pending"], ["c_probe", "c_peek"])


if __name__ == "__main__":
    unittest.main()
