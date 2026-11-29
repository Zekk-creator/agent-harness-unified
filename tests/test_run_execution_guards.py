"""Run 级并发保护：工具 ID 去重、跨 run 不重放、resume 单执行者。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import unittest

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.errors import ConcurrencyConflictError
from agent_harness.core.types import (
    ApprovalDecision,
    RiskLevel,
    RunStatus,
    Session,
    ToolCall,
    utc_now,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import tool
from agent_harness.tools.registry import ToolRegistry


class TestToolIdScoping(unittest.IsolatedAsyncioTestCase):
    async def test_same_tool_id_in_a_new_run_executes_again(self) -> None:
        calls: list[str] = []

        @tool(name="do_work", risk_level=RiskLevel.LOW)
        def do_work(x: str) -> str:
            calls.append(x)
            return f"executed:{x}"

        registry = ToolRegistry()
        registry.register(do_work)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="ids", allowed_tools=["do_work"])
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="call_0", name="do_work", arguments={"x": "one"})
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="first done", finish_reason="stop"),
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="call_0", name="do_work", arguments={"x": "two"})
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="second done", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )

        first = await runtime.run_and_return(
            session_id=session.session_id, user_input="first"
        )
        self.assertEqual(first.status, RunStatus.COMPLETED)
        second = await runtime.run_and_return(
            session_id=session.session_id, user_input="second"
        )
        self.assertEqual(second.status, RunStatus.COMPLETED)
        self.assertEqual(calls, ["one", "two"])

        tool_messages = [
            message
            for message in await storage.list_messages(session.session_id)
            if message.role.value == "tool"
        ]
        self.assertEqual([m.tool_call_id for m in tool_messages], ["call_0", "call_0"])

    async def test_same_tool_id_in_later_step_executes_again(self) -> None:
        calls: list[str] = []

        @tool(name="do_work", risk_level=RiskLevel.LOW)
        def do_work(x: str) -> str:
            calls.append(x)
            return f"executed:{x}"

        registry = ToolRegistry()
        registry.register(do_work)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="ids-step", allowed_tools=["do_work"])
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="call_0", name="do_work", arguments={"x": "one"})
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="call_0", name="do_work", arguments={"x": "two"})
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="done", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        self.assertEqual(run.status, RunStatus.COMPLETED, run.error_message)
        self.assertEqual(calls, ["one", "two"])
        tool_messages = [
            message
            for message in await storage.list_messages(session.session_id)
            if message.role.value == "tool"
        ]
        self.assertEqual(len(tool_messages), 2)
        self.assertIn("executed:one", tool_messages[0].content)
        self.assertIn("executed:two", tool_messages[1].content)

    async def test_duplicate_ids_in_one_response_fail_the_run(self) -> None:
        calls: list[str] = []

        @tool(name="do_work", risk_level=RiskLevel.LOW)
        def do_work(x: str) -> str:
            calls.append(x)
            return x

        registry = ToolRegistry()
        registry.register(do_work)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="duplicate", allowed_tools=["do_work"])
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="dup", name="do_work", arguments={"x": "a"}),
                        ToolCall(id="dup", name="do_work", arguments={"x": "b"}),
                    ],
                    finish_reason="tool_calls",
                )
            ]
        )
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "DUPLICATE_TOOL_CALL_ID")
        self.assertEqual(calls, [])


class TestApprovalBinding(unittest.IsolatedAsyncioTestCase):
    async def test_same_tool_id_with_different_args_needs_new_approval(self) -> None:
        executed: list[str] = []

        @tool(name="danger_args", risk_level=RiskLevel.HIGH, requires_approval=True)
        def danger_args(target: str) -> str:
            executed.append(target)
            return f"done:{target}"

        registry = ToolRegistry()
        registry.register(danger_args)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="approval-binding", allowed_tools=["danger_args"])
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="same", name="danger_args", arguments={"target": "a"}
                        )
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="same", name="danger_args", arguments={"target": "b"}
                        )
                    ],
                    finish_reason="tool_calls",
                ),
            ]
        )
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )
        first = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        self.assertEqual(first.status, RunStatus.WAITING_APPROVAL)
        approval = (await storage.list_approvals(run_id=first.run_id))[0]
        await storage.decide_approval(
            approval.approval_id,
            ApprovalDecision(approved=True, reviewer="bob"),
        )
        second = await runtime.resume_run(run_id=first.run_id)
        self.assertEqual(second.status, RunStatus.WAITING_APPROVAL)
        self.assertEqual(executed, ["a"])
        pending = await storage.list_approvals(run_id=first.run_id)
        self.assertEqual(len(pending), 2)
        self.assertIn(
            "b",
            {item.arguments.get("target") for item in pending if item.status.value == "pending"},
        )


class TestResumeExecutionLock(unittest.IsolatedAsyncioTestCase):
    async def _paused_two_tool_run(self, execution_delay: float = 0.1):
        executed: dict[str, int] = {"high": 0, "side": 0}

        @tool(name="needs_ok", risk_level=RiskLevel.HIGH, requires_approval=True)
        async def needs_ok() -> str:
            executed["high"] += 1
            await asyncio.sleep(execution_delay)
            return "high done"

        @tool(name="side_effect", risk_level=RiskLevel.LOW)
        async def side_effect() -> str:
            executed["side"] += 1
            return "side done"

        registry = ToolRegistry()
        registry.register(needs_ok)
        registry.register(side_effect)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="resume-lock", allowed_tools=["needs_ok", "side_effect"])
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="c_high", name="needs_ok", arguments={}),
                        ToolCall(id="c_side", name="side_effect", arguments={}),
                    ],
                    finish_reason="tool_calls",
                )
            ]
        )
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=registry
        )
        paused = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        approval = (await storage.list_approvals(run_id=paused.run_id))[0]
        await storage.decide_approval(
            approval.approval_id,
            ApprovalDecision(approved=True, reviewer="bob"),
        )
        return runtime, storage, provider, paused.run_id, executed

    async def test_concurrent_resume_executes_pending_batch_once(self) -> None:
        runtime, storage, provider, run_id, executed = await self._paused_two_tool_run()
        provider.enqueue(ModelResponse(content="done", finish_reason="stop"))
        results = await asyncio.gather(
            runtime.resume_run(run_id=run_id),
            runtime.resume_run(run_id=run_id),
            return_exceptions=True,
        )
        self.assertEqual(executed["side"], 1, results)
        self.assertEqual(executed["high"], 1, results)
        self.assertEqual(
            sum(1 for item in results if isinstance(item, ConcurrencyConflictError)),
            1,
            results,
        )
        self.assertEqual(
            sum(
                1
                for item in results
                if getattr(item, "status", None) == RunStatus.COMPLETED
            ),
            1,
            results,
        )

    async def test_stale_execution_lock_can_be_taken_over(self) -> None:
        runtime, storage, provider, run_id, executed = await self._paused_two_tool_run(
            execution_delay=0.0
        )
        stale = await storage.get_run(run_id)
        stale.execution_token = "stale"
        stale.execution_started_at = utc_now() - timedelta(seconds=1000)
        await storage.update_run(stale)
        provider.enqueue(ModelResponse(content="done", finish_reason="stop"))

        resumed = await runtime.resume_run(run_id=run_id)
        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(executed["side"], 1)
        self.assertIsNone((await storage.get_run(run_id)).execution_token)


if __name__ == "__main__":
    unittest.main()
