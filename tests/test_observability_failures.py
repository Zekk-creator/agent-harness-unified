"""可观测写入失败不能改变 run 的最终结果。"""

from __future__ import annotations

import unittest

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.errors import ProviderError
from agent_harness.core.types import RunStatus, Session
from agent_harness.providers.base import ModelProvider, ModelRequest
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class FailingProvider(ModelProvider):
    default_model = "failing"

    async def generate(self, request: ModelRequest):
        raise ProviderError("provider down", retryable=False)

    async def stream(self, request: ModelRequest):
        raise ProviderError("provider down", retryable=False)
        yield  # pragma: no cover


class FailingObservabilityStorage(InMemoryStorage):
    async def save_trace_span(self, span) -> None:
        raise RuntimeError("trace backend down")

    async def save_checkpoint(self, checkpoint) -> None:
        raise RuntimeError("checkpoint backend down")


class TestObservabilityFailures(unittest.IsolatedAsyncioTestCase):
    async def test_successful_run_survives_trace_and_checkpoint_failures(self) -> None:
        storage = FailingObservabilityStorage()
        session = await storage.create_session(Session(title="obs"))
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="hello"
        )
        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertIsNotNone(run.final_output)
        self.assertEqual(await storage.list_checkpoints(run.run_id), [])

    async def test_provider_error_is_not_masked_by_trace_failure(self) -> None:
        storage = FailingObservabilityStorage()
        session = await storage.create_session(Session(title="obs-error"))
        runtime = AgentRuntime(
            provider=FailingProvider(),
            storage=storage,
            tool_registry=ToolRegistry(),
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="hello"
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "PROVIDER_ERROR")


if __name__ == "__main__":
    unittest.main()
