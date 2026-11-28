"""高危工具防重复执行（调用流水 + 幂等键）回归测试。"""

from __future__ import annotations

import unittest

from pydantic import BaseModel

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import (
    ApprovalDecision,
    RiskLevel,
    RunStatus,
    Session,
    ToolCall,
    ToolInvocation,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool
from agent_harness.tools.registry import ToolRegistry


class DangerArgs(BaseModel):
    target: str = "x"


class TestExactlyOnceHighRisk(unittest.IsolatedAsyncioTestCase):
    async def _paused_run(self, storage, registry, provider):
        session = await storage.create_session(
            Session(title="exactly-once", allowed_tools=["danger"], user_roles=("ops",))
        )
        runtime = AgentRuntime(provider=provider, storage=storage, tool_registry=registry)
        paused = await runtime.run_and_return(
            session_id=session.session_id,
            user_input="do the dangerous thing",
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)
        return runtime, paused

    async def test_started_invocation_blocks_reexecution(self) -> None:
        executed = {"n": 0}

        @tool(
            name="danger",
            args_schema=DangerArgs,
            risk_level=RiskLevel.HIGH,
            requires_approval=True,
        )
        async def danger(args: DangerArgs, ctx: ToolContext) -> str:
            executed["n"] += 1
            return "executed"

        registry = ToolRegistry()
        registry.register(danger)
        storage = InMemoryStorage()
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id="c_danger", name="danger", arguments={"target": "x"})],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="done", finish_reason="stop"),
            ]
        )
        runtime, paused = await self._paused_run(storage, registry, provider)

        # 模拟"工具已开始执行、进程崩溃、结果未落库"
        await storage.begin_tool_invocation(
            ToolInvocation(
                run_id=paused.run_id,
                session_id=paused.session_id,
                tool_call_id="c_danger",
                tool_name="danger",
                idempotency_key=f"{paused.run_id}:c_danger",
            )
        )

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )

        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(executed["n"], 0, "started 状态必须阻止重复执行")

        messages = await storage.list_messages(paused.session_id)
        tool_msg = next(
            m for m in messages if m.role.value == "tool" and m.tool_call_id == "c_danger"
        )
        self.assertIn("结果未知", tool_msg.content)

    async def test_succeeded_invocation_replays_cached_output(self) -> None:
        executed = {"n": 0}

        @tool(
            name="danger",
            args_schema=DangerArgs,
            risk_level=RiskLevel.HIGH,
            requires_approval=True,
        )
        async def danger(args: DangerArgs, ctx: ToolContext) -> str:
            executed["n"] += 1
            return "executed"

        registry = ToolRegistry()
        registry.register(danger)
        storage = InMemoryStorage()
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id="c_danger", name="danger", arguments={"target": "x"})],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="done", finish_reason="stop"),
            ]
        )
        runtime, paused = await self._paused_run(storage, registry, provider)

        await storage.begin_tool_invocation(
            ToolInvocation(
                run_id=paused.run_id,
                session_id=paused.session_id,
                tool_call_id="c_danger",
                tool_name="danger",
                idempotency_key=f"{paused.run_id}:c_danger",
            )
        )
        await storage.finish_tool_invocation(
            paused.run_id, "c_danger", "succeeded", "cached-result"
        )

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )
        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(executed["n"], 0, "已有成功结果时不应重复执行")

        messages = await storage.list_messages(paused.session_id)
        tool_msg = next(
            m for m in messages if m.role.value == "tool" and m.tool_call_id == "c_danger"
        )
        self.assertEqual(tool_msg.content, "cached-result")

    async def test_normal_high_risk_execution_records_invocation_and_key(self) -> None:
        seen: dict[str, str] = {}

        @tool(
            name="danger",
            args_schema=DangerArgs,
            risk_level=RiskLevel.HIGH,
            requires_approval=True,
        )
        async def danger(args: DangerArgs, ctx: ToolContext) -> str:
            seen["key"] = ctx.idempotency_key
            return "executed"

        registry = ToolRegistry()
        registry.register(danger)
        storage = InMemoryStorage()
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id="c_danger", name="danger", arguments={"target": "x"})],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="done", finish_reason="stop"),
            ]
        )
        runtime, paused = await self._paused_run(storage, registry, provider)

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )
        self.assertEqual(resumed.status, RunStatus.COMPLETED)

        invocation = await storage.get_tool_invocation(paused.run_id, "c_danger")
        self.assertIsNotNone(invocation)
        self.assertEqual(invocation.status, "succeeded")
        self.assertEqual(invocation.output, "executed")
        self.assertEqual(seen["key"], f"{paused.run_id}:c_danger")


if __name__ == "__main__":
    unittest.main()
