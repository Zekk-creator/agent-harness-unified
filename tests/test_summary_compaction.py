"""滚动摘要压缩回归测试：超窗口时调用摘要、持久化 summary/cursor，并计入 token 预算。"""

from __future__ import annotations

import unittest
from collections import deque

from agent_harness.config import RuntimeSettings
from agent_harness.core.context import ContextManager
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import RunStatus, Session, Usage
from agent_harness.providers.base import ModelChunk, ModelProvider, ModelRequest, ModelResponse
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class SummaryProvider(ModelProvider):
    default_model = "summary-provider"

    def __init__(self) -> None:
        self.main = deque(
            [
                ModelResponse(
                    content="第一轮回答 " * 80,
                    usage=Usage(total_tokens=50),
                    finish_reason="stop",
                ),
                ModelResponse(
                    content="第二轮回答",
                    usage=Usage(total_tokens=50),
                    finish_reason="stop",
                ),
            ]
        )
        self.summary_requests = 0
        self.main_prompts: list[str] = []

    async def generate(self, request: ModelRequest) -> ModelResponse:
        prompt = request.messages[-1].content
        if "合并成一段" in prompt:
            self.summary_requests += 1
            return ModelResponse(
                content="摘要：用户先询问华东区Q3指标，随后关心余额。",
                usage=Usage(total_tokens=25),
                finish_reason="stop",
            )
        return self.main.popleft()

    async def stream(self, request: ModelRequest):
        self.main_prompts.append("\n".join(message.content for message in request.messages))
        response = self.main.popleft()
        if response.content:
            yield ModelChunk(delta_content=response.content, model=self.default_model)
        yield ModelChunk(
            tool_calls=response.tool_calls,
            usage=response.usage,
            finish_reason=response.finish_reason,
            model=self.default_model,
        )


class TestSummaryCompaction(unittest.IsolatedAsyncioTestCase):
    async def test_summary_is_persisted_and_counted(self) -> None:
        provider = SummaryProvider()
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="summary"))
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=ToolRegistry(),
            context_manager=ContextManager(max_context_tokens=1000),
            runtime_settings=RuntimeSettings(context_max_tokens=1000, max_total_tokens=100000),
        )

        first = await runtime.run_and_return(
            session_id=session.session_id,
            user_input="第一轮超长提问 " * 80,
        )
        self.assertEqual(first.status, RunStatus.COMPLETED)
        self.assertEqual(provider.summary_requests, 0)

        second = await runtime.run_and_return(
            session_id=session.session_id,
            user_input="现在帮我算下余额",
        )

        self.assertEqual(second.status, RunStatus.COMPLETED)
        self.assertEqual(provider.summary_requests, 1)
        self.assertEqual(second.usage.total_tokens, 50 + 25)

        stored = await storage.get_session(session.session_id)
        self.assertIsNotNone(stored)
        self.assertEqual(
            stored.metadata.get("compacted_summary"),
            "摘要：用户先询问华东区Q3指标，随后关心余额。",
        )
        compacted_ids = stored.metadata.get("compacted_message_ids") or []
        self.assertEqual(len(compacted_ids), 1)

        # 第二轮真正发给模型的 prompt 应带摘要，且不再包含被压缩的原始长文本
        second_prompt = provider.main_prompts[1]
        self.assertIn("摘要：用户先询问华东区Q3指标", second_prompt)
        self.assertNotIn("第一轮超长提问", second_prompt)


if __name__ == "__main__":
    unittest.main()
