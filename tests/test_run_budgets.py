"""预算执行：max_tokens 下发、usage 兜底、工具批墙钟与 tool_calls 上限。"""

from __future__ import annotations

import asyncio
import unittest

from agent_harness.config import RuntimeSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import (
    RiskLevel,
    RunStatus,
    Session,
    ToolCall,
    Usage,
)
from agent_harness.providers.base import ModelChunk, ModelProvider, ModelRequest, ModelResponse
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import tool
from agent_harness.tools.registry import ToolRegistry


class RecordingProvider(ModelProvider):
    default_model = "recording"

    def __init__(self, *, usage: Usage | None = None) -> None:
        self.requests: list[ModelRequest] = []
        self.usage = usage

    async def generate(self, request: ModelRequest) -> ModelResponse:
        self.requests.append(request)
        return ModelResponse(
            content="generated",
            usage=self.usage or Usage(),
            finish_reason="stop",
            model="recording",
        )

    async def stream(self, request: ModelRequest):
        self.requests.append(request)
        yield ModelChunk(
            delta_content="hello",
            usage=self.usage,
            finish_reason="stop",
            model="recording",
        )


class ToolCallProvider(ModelProvider):
    default_model = "tools"

    def __init__(self, calls: list[ToolCall], **kwargs) -> None:
        self.calls = calls
        self.kwargs = kwargs
        self.requests = 0

    async def generate(self, request: ModelRequest) -> ModelResponse:
        raise AssertionError("not used")

    async def stream(self, request: ModelRequest):
        self.requests += 1
        yield ModelChunk(
            tool_calls=self.calls,
            usage=Usage(total_tokens=5),
            finish_reason="tool_calls",
            model="tools",
        )


class TestRunBudgets(unittest.IsolatedAsyncioTestCase):
    async def _run(self, provider, *, runtime_settings: RuntimeSettings, registry=None):
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="budget"))
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=registry or ToolRegistry(),
            runtime_settings=runtime_settings,
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        return run, storage, session

    async def test_model_timeout_interrupts_stream_and_fails_run(self) -> None:
        closed = asyncio.Event()

        class SlowProvider(RecordingProvider):
            async def stream(self, request):
                try:
                    await asyncio.sleep(2)
                    yield ModelChunk(delta_content="too late", finish_reason="stop")
                finally:
                    closed.set()

        run, _, _ = await asyncio.wait_for(
            self._run(
                SlowProvider(), runtime_settings=RuntimeSettings(run_timeout_seconds=0.05)
            ),
            timeout=1,
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "BUDGET_EXCEEDED")
        self.assertTrue(closed.is_set())

    async def test_length_response_fails_instead_of_completing(self) -> None:
        class TruncatedProvider(RecordingProvider):
            async def stream(self, request):
                yield ModelChunk(delta_content='{"partial":', finish_reason="length")

        run, _, _ = await self._run(TruncatedProvider(), runtime_settings=RuntimeSettings())
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "MODEL_OUTPUT_TRUNCATED")
        self.assertIsNone(run.final_output)

    async def test_max_output_tokens_is_sent_to_provider(self) -> None:
        provider = RecordingProvider(usage=Usage(prompt_tokens=5, completion_tokens=3, total_tokens=8))
        run, _, _ = await self._run(
            provider,
            runtime_settings=RuntimeSettings(max_output_tokens=123, max_total_tokens=1000),
        )
        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertEqual(provider.requests[0].max_tokens, 123)

    async def test_missing_usage_is_estimated(self) -> None:
        provider = RecordingProvider(usage=None)
        run, _, _ = await self._run(
            provider,
            runtime_settings=RuntimeSettings(max_total_tokens=1000),
        )
        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertGreater(run.usage.total_tokens, 0)
        self.assertEqual(
            run.usage.total_tokens,
            run.usage.prompt_tokens + run.usage.completion_tokens,
        )

    async def test_token_budget_overshoot_fails_run(self) -> None:
        provider = RecordingProvider(
            usage=Usage(prompt_tokens=10, completion_tokens=10, total_tokens=20)
        )
        run, _, _ = await self._run(
            provider,
            runtime_settings=RuntimeSettings(max_total_tokens=10),
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "BUDGET_EXCEEDED")

    async def test_too_many_tool_calls_fails_before_execution(self) -> None:
        executed: list[str] = []

        @tool(name="noop", risk_level=RiskLevel.LOW)
        def noop(index: int) -> str:
            executed.append(str(index))
            return "ok"

        registry = ToolRegistry()
        registry.register(noop)
        calls = [
            ToolCall(id=f"c{i}", name="noop", arguments={"index": i})
            for i in range(3)
        ]
        run, storage, session = await self._run(
            ToolCallProvider(calls),
            runtime_settings=RuntimeSettings(max_tool_calls_per_step=2),
            registry=registry,
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "TOO_MANY_TOOL_CALLS")
        self.assertEqual(executed, [])
        messages = await storage.list_messages(session.session_id)
        self.assertEqual([m for m in messages if m.role.value == "tool"], [])

    async def test_tool_batch_deadline_marks_remaining_calls_unexecuted(self) -> None:
        executed: list[str] = []

        @tool(name="slow", risk_level=RiskLevel.LOW)
        async def slow() -> str:
            executed.append("slow")
            await asyncio.sleep(0.1)
            return "slow done"

        @tool(name="after_slow", risk_level=RiskLevel.LOW)
        def after_slow() -> str:
            executed.append("after")
            return "after done"

        registry = ToolRegistry()
        registry.register(slow)
        registry.register(after_slow)
        calls = [
            ToolCall(id="c_slow", name="slow", arguments={}),
            ToolCall(id="c_after", name="after_slow", arguments={}),
        ]
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="deadline", allowed_tools=["slow", "after_slow"])
        )
        runtime = AgentRuntime(
            provider=ToolCallProvider(calls),
            storage=storage,
            tool_registry=registry,
            runtime_settings=RuntimeSettings(
                run_timeout_seconds=0.05, max_total_tokens=10000
            ),
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "BUDGET_EXCEEDED")
        self.assertEqual(executed, ["slow"])
        tool_messages = [
            m
            for m in await storage.list_messages(session.session_id)
            if m.role.value == "tool"
        ]
        self.assertEqual(
            {m.tool_call_id for m in tool_messages}, {"c_slow", "c_after"}
        )
        self.assertIn("超时", next(m.content for m in tool_messages if m.tool_call_id == "c_after"))


if __name__ == "__main__":
    unittest.main()
