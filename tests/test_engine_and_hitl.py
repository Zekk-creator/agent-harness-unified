"""End-to-end runtime tests covering ReAct loop, tool retries, budgets, checkpoints, and HITL."""

from __future__ import annotations

import unittest

from agent_harness.config import RuntimeSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import (
    ApprovalDecision,
    ApprovalStatus,
    Message,
    RiskLevel,
    Role,
    RunStatus,
    Session,
    ToolCall,
    Usage,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import tool
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolExecutor, ToolRegistry


class TestAgentRuntimeAndHITL(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.storage = InMemoryStorage()
        self.registry = ToolRegistry()
        self.registry.register_many(create_default_tools())
        self.session = await self.storage.create_session(
            Session(tenant_id="acme", user_id="u1", title="Test Session")
        )

    async def test_multi_step_tool_loop_checkpoints_and_traces(self) -> None:
        provider = MockProvider(
            responses=[
                ModelResponse(
                    content="Let me calculate that.",
                    tool_calls=[
                        ToolCall(id="call_1", name="calculator", arguments={"expression": "(12 + 8) * 3.5"})
                    ],
                    usage=Usage(prompt_tokens=40, completion_tokens=15, total_tokens=55),
                    finish_reason="tool_calls",
                ),
                ModelResponse(
                    content="The answer is 70.0.",
                    usage=Usage(prompt_tokens=60, completion_tokens=12, total_tokens=72),
                    finish_reason="stop",
                ),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )
        run = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="What is (12 + 8) * 3.5?",
        )

        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertEqual(run.final_output, "The answer is 70.0.")
        self.assertEqual(run.current_step, 2)
        self.assertEqual(run.usage.total_tokens, 127)

        checkpoints = await self.storage.list_checkpoints(run.run_id)
        self.assertGreaterEqual(len(checkpoints), 2)
        self.assertEqual(checkpoints[-1].status, RunStatus.COMPLETED)

        spans = await self.storage.list_trace_spans(run.run_id)
        kinds = {s.kind for s in spans}
        self.assertEqual(kinds, {"run", "llm", "tool"})

        messages = await self.storage.list_messages(self.session.session_id)
        tool_msgs = [m for m in messages if m.role.value == "tool"]
        self.assertEqual(len(tool_msgs), 1)
        self.assertIn("70.0", tool_msgs[0].content)

    async def test_run_alias_returns_completed_state(self) -> None:
        provider = MockProvider(
            responses=[
                ModelResponse(
                    content="ok",
                    usage=Usage(prompt_tokens=5, completion_tokens=5, total_tokens=10),
                    finish_reason="stop",
                )
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )
        run = await runtime.run(
            session_id=self.session.session_id,
            user_input="hello",
        )
        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertEqual(run.final_output, "ok")

    async def test_hitl_approval_pause_and_resume_approved(self) -> None:
        provider = MockProvider(
            responses=[
                ModelResponse(
                    content="I need to restart the production worker.",
                    tool_calls=[
                        ToolCall(
                            id="call_admin_1",
                            name="execute_admin_action",
                            arguments={"target": "worker-01", "action": "restart"},
                        )
                    ],
                    usage=Usage(prompt_tokens=30, completion_tokens=20, total_tokens=50),
                    finish_reason="tool_calls",
                ),
                ModelResponse(
                    content="Restart completed on worker-01.",
                    usage=Usage(prompt_tokens=50, completion_tokens=10, total_tokens=60),
                    finish_reason="stop",
                ),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )

        paused = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="Restart worker-01",
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)
        self.assertIsNotNone(paused.pending_approval_id)

        approvals = await self.storage.list_approvals(run_id=paused.run_id)
        self.assertEqual(len(approvals), 1)
        self.assertEqual(approvals[0].status, ApprovalStatus.PENDING)
        self.assertEqual(approvals[0].tool_name, "execute_admin_action")

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice", comment="LGTM"),
        )
        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(resumed.final_output, "Restart completed on worker-01.")

        updated_appr = await self.storage.get_approval(approvals[0].approval_id)
        self.assertIsNotNone(updated_appr)
        self.assertEqual(updated_appr.status, ApprovalStatus.APPROVED)

    async def test_hitl_approval_rejected_skips_execution(self) -> None:
        executed = {"count": 0}

        @tool(name="dangerous_op", risk_level=RiskLevel.CRITICAL, requires_approval=True)
        def dangerous_op(resource: str) -> str:
            executed["count"] += 1
            return f"deleted {resource}"

        self.registry.register(dangerous_op)
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="call_del", name="dangerous_op", arguments={"resource": "prod-db"})
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(
                    content="Understood, I did not execute the deletion.",
                    finish_reason="stop",
                ),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )

        paused = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="Delete prod-db",
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=False, reviewer="bob", comment="Too risky"),
        )
        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(executed["count"], 0)
        self.assertIn("did not execute", resumed.final_output or "")

    async def test_approved_tool_runs_while_run_is_still_waiting_approval(self) -> None:
        """审批通过后，工具执行期间 run 必须仍是 WAITING_APPROVAL。

        否则"状态已 RUNNING、工具还没执行"之间崩溃，run 会永远卡住且无法 resume。
        """
        status_seen: dict[str, RunStatus] = {}
        run_id_holder: dict[str, str] = {}

        @tool(name="status_probe", risk_level=RiskLevel.HIGH, requires_approval=True)
        async def status_probe() -> str:
            run = await self.storage.get_run(run_id_holder["run_id"])
            assert run is not None
            status_seen["status"] = run.status
            return "probe done"

        self.registry.register(status_probe)
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id="call_probe", name="status_probe", arguments={})],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="all done", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )
        paused = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="probe status",
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)
        run_id_holder["run_id"] = paused.run_id

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )

        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(status_seen["status"], RunStatus.WAITING_APPROVAL)

    async def test_resume_skips_already_completed_tool_call(self) -> None:
        """工具已执行且消息已落库、但 run 状态未更新时，resume 不应重复执行。"""
        executed = {"n": 0}

        @tool(name="replay_probe", risk_level=RiskLevel.HIGH, requires_approval=True)
        async def replay_probe() -> str:
            executed["n"] += 1
            return "executed"

        self.registry.register(replay_probe)
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id="call_replay", name="replay_probe", arguments={})],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="done", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )
        paused = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="replay probe",
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)

        # 模拟崩溃现场：工具已执行、tool 消息已落库，但 run 状态还停在 WAITING_APPROVAL
        await self.storage.append_message(
            paused.session_id,
            Message(
                role=Role.TOOL,
                name="replay_probe",
                tool_call_id="call_replay",
                content="executed-before-crash",
            ),
            run_id=paused.run_id,
        )

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )

        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(executed["n"], 0, "已有 tool 响应的调用不应重复执行")

    async def test_repeated_identical_tool_calls_trip_loop_detector(self) -> None:
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id=f"c_loop_{i}", name="utc_clock", arguments={})],
                    finish_reason="tool_calls",
                )
                for i in range(3)
            ]
            + [ModelResponse(content="fresh run", finish_reason="stop")]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )

        run = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="loop forever",
        )

        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "LOOP_DETECTED")

        messages = await self.storage.list_messages(self.session.session_id)
        tool_messages = [msg for msg in messages if msg.role == Role.TOOL]
        self.assertEqual(len(tool_messages), 3, "两次执行 + 一次熔断占位响应")
        self.assertTrue(any("连续使用相同参数" in msg.content for msg in tool_messages))
        for msg in messages:
            if msg.role == Role.ASSISTANT:
                for call in msg.tool_calls:
                    self.assertTrue(
                        any(tool_msg.tool_call_id == call.id for tool_msg in tool_messages),
                        "熔断后也必须保持 tool_calls/tool 响应成对",
                    )

        # 新 run 的指纹窗口应重新开始，不受上一轮影响
        second = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="fresh question",
        )
        self.assertEqual(second.status, RunStatus.COMPLETED)

    async def test_multiple_high_risk_calls_use_sequential_approval_queue(self) -> None:
        executed: list[str] = []

        @tool(name="danger_a", risk_level=RiskLevel.HIGH, requires_approval=True)
        async def danger_a(target: str) -> str:
            executed.append(f"a:{target}")
            return f"a:{target}"

        @tool(name="danger_b", risk_level=RiskLevel.HIGH, requires_approval=True)
        async def danger_b(target: str) -> str:
            executed.append(f"b:{target}")
            return f"b:{target}"

        self.registry.register(danger_a)
        self.registry.register(danger_b)
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="c_a", name="danger_a", arguments={"target": "x"}),
                        ToolCall(id="c_b", name="danger_b", arguments={"target": "y"}),
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="all done", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )

        paused = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="do both",
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)
        self.assertEqual(len(paused.pending_tool_calls), 2)

        first = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )
        self.assertEqual(first.status, RunStatus.WAITING_APPROVAL)
        self.assertEqual(len(first.pending_tool_calls), 1)
        self.assertEqual(executed, ["a:x"])

        second = await runtime.resume_run(
            run_id=first.run_id,
            decision=ApprovalDecision(approved=True, reviewer="bob"),
        )
        self.assertEqual(second.status, RunStatus.COMPLETED)
        self.assertEqual(executed, ["a:x", "b:y"])

        approvals = await self.storage.list_approvals(run_id=paused.run_id)
        self.assertEqual(len(approvals), 2)
        self.assertTrue(all(item.status == ApprovalStatus.APPROVED for item in approvals))

    async def test_budget_exceeded_marks_run_failed(self) -> None:
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id="c1", name="utc_clock", arguments={})],
                    finish_reason="tool_calls",
                ),
                ModelResponse(
                    tool_calls=[ToolCall(id="c2", name="utc_clock", arguments={})],
                    finish_reason="tool_calls",
                ),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
            runtime_settings=RuntimeSettings(max_steps=1),
        )
        run = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="Loop forever",
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "BUDGET_EXCEEDED")

    async def test_flaky_tool_retries_and_recovers(self) -> None:
        attempts = {"n": 0}

        @tool(name="flaky_service", max_retries=2, idempotent=True)
        async def flaky_service(item: str) -> dict[str, str]:
            attempts["n"] += 1
            if attempts["n"] < 2:
                raise RuntimeError("transient network blip")
            return {"item": item, "status": "ok"}

        self.registry.register(flaky_service)
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[ToolCall(id="c_flaky", name="flaky_service", arguments={"item": "order-9"})],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="Order-9 synced.", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=self.storage,
            tool_registry=self.registry,
        )
        run = await runtime.run_and_return(
            session_id=self.session.session_id,
            user_input="Sync order-9",
        )
        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertEqual(attempts["n"], 2)

    async def test_high_risk_tool_is_not_retried(self) -> None:
        calls = {"n": 0}

        @tool(name="dangerous_retry", risk_level=RiskLevel.HIGH, max_retries=3)
        async def dangerous_retry(target: str) -> str:
            calls["n"] += 1
            raise RuntimeError("boom")

        registry = ToolRegistry()
        registry.register(dangerous_retry)
        executor = ToolExecutor(registry)
        result = await executor.execute(
            ToolCall(id="c_danger", name="dangerous_retry", arguments={"target": "x"})
        )

        self.assertFalse(result.ok)
        self.assertEqual(calls["n"], 1, "高危工具不应被自动重试")
        self.assertEqual(result.attempts, 1)


if __name__ == "__main__":
    unittest.main()
