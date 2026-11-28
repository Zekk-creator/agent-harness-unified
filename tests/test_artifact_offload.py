"""超长工具输出外部卸载与 read_artifact 分页回归测试。"""

from __future__ import annotations

import re
import unittest
from collections import deque

from agent_harness.config import RuntimeSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import Role, RunStatus, Session, ToolCall
from agent_harness.providers.base import ModelChunk, ModelProvider, ModelRequest, ModelResponse
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool
from agent_harness.tools.builtins import ReadArtifactArgs, create_artifact_tool
from agent_harness.tools.registry import ToolRegistry


LONG_OUTPUT = "START_" + ("x" * 5000) + "_TAIL_SECRET_8899"
TAIL = "_TAIL_SECRET_8899"


class CallbackProvider(ModelProvider):
    default_model = "callback"

    def __init__(self, handler) -> None:
        self._handler = handler
        self.requests: list[ModelRequest] = []

    async def generate(self, request: ModelRequest) -> ModelResponse:
        self.requests.append(request)
        return self._handler(request)

    async def stream(self, request: ModelRequest):
        self.requests.append(request)
        response = self._handler(request)
        if response.content:
            yield ModelChunk(delta_content=response.content, model=self.default_model)
        yield ModelChunk(
            tool_calls=response.tool_calls,
            usage=response.usage,
            finish_reason=response.finish_reason,
            model=self.default_model,
        )


class TestArtifactOffload(unittest.IsolatedAsyncioTestCase):
    async def test_long_output_offloaded_and_model_pages_to_tail(self) -> None:
        @tool(name="long_tool", description="return a very long output")
        async def long_tool(topic: str) -> str:
            return LONG_OUTPUT

        registry = ToolRegistry()
        registry.register(long_tool)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="artifact", allowed_tools=["long_tool"])
        )

        calls = deque(range(3))

        def handler(request: ModelRequest) -> ModelResponse:
            index = calls.popleft()
            if index == 0:
                return ModelResponse(
                    tool_calls=[ToolCall(id="c_long", name="long_tool", arguments={"topic": "x"})],
                    finish_reason="tool_calls",
                )
            if index == 1:
                last = request.messages[-1]
                match = re.search(r"art_[a-z0-9]+", last.content)
                assert match is not None
                artifact_id = match.group(0)
                return ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="c_read",
                            name="read_artifact",
                            arguments={
                                "artifact_id": artifact_id,
                                "offset": 4900,
                                "limit": 800,
                            },
                        )
                    ],
                    finish_reason="tool_calls",
                )
            assert TAIL in request.messages[-1].content
            return ModelResponse(content="查到了末尾密钥", finish_reason="stop")

        provider = CallbackProvider(handler)
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=registry,
            runtime_settings=RuntimeSettings(tool_output_max_chars=2000),
        )

        run = await runtime.run_and_return(
            session_id=session.session_id,
            user_input="读取长报告末尾",
        )

        self.assertEqual(run.status, RunStatus.COMPLETED)
        messages = await storage.list_messages(session.session_id)
        first_tool = next(
            msg for msg in messages if msg.role == Role.TOOL and msg.tool_call_id == "c_long"
        )
        self.assertIn("art_", first_tool.content)
        self.assertNotIn(TAIL, first_tool.content, "预览里不应包含完整尾部")
        self.assertIn("read_artifact", first_tool.content)

        read_tool = next(
            msg for msg in messages if msg.role == Role.TOOL and msg.tool_call_id == "c_read"
        )
        self.assertIn(TAIL, read_tool.content)
        self.assertIn("分页信息", read_tool.content)

    async def test_artifact_is_scoped_to_session(self) -> None:
        storage = InMemoryStorage()
        owner = await storage.create_session(Session(title="owner"))
        intruder = await storage.create_session(Session(title="intruder"))
        artifact_id = await storage.save_artifact(owner.session_id, "run-1", LONG_OUTPUT)

        tool_spec = create_artifact_tool(storage)
        result = await tool_spec.handler(
            ReadArtifactArgs(artifact_id=artifact_id, offset=0, limit=100),
            ToolContext(session_id=intruder.session_id),
        )
        self.assertIn("读取失败", result)

        result = await tool_spec.handler(
            ReadArtifactArgs(artifact_id=artifact_id, offset=0, limit=100),
            ToolContext(session_id=owner.session_id),
        )
        self.assertIn("START_", result)


if __name__ == "__main__":
    unittest.main()
