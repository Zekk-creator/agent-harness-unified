"""基础负载/混沌回归：并发 run、worker 抢占、provider 故障。"""

from __future__ import annotations

import asyncio
import unittest

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.errors import ProviderError
from agent_harness.core.types import RunState, RunStatus, Session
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


class TestLoadChaos(unittest.IsolatedAsyncioTestCase):
    async def test_concurrent_runs_all_complete(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(),
            storage=storage,
            tool_registry=ToolRegistry(),
        )

        async def one(index: int):
            session = await storage.create_session(Session(title=f"load-{index}"))
            return await runtime.run_and_return(
                session_id=session.session_id, user_input=f"hello {index}"
            )

        runs = await asyncio.gather(*(one(i) for i in range(20)))
        self.assertEqual(len(runs), 20)
        self.assertTrue(all(run.status == RunStatus.COMPLETED for run in runs))
        self.assertTrue(all(run.final_output for run in runs))

    async def test_expired_lease_can_be_reclaimed(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="lease-chaos"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.PENDING)
        )
        first = await storage.claim_pending_run("worker-a", 1)
        self.assertIsNotNone(first)
        await asyncio.sleep(1.1)
        second = await storage.claim_pending_run("worker-b", 30)
        self.assertIsNotNone(second)
        self.assertEqual(second.run_id, run.run_id)
        self.assertEqual(second.lease_owner, "worker-b")
        self.assertEqual(second.attempts, 2)

    async def test_only_one_worker_claims_pending_run(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="race"))
        await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.PENDING)
        )
        claims = await asyncio.gather(
            storage.claim_pending_run("worker-a", 30),
            storage.claim_pending_run("worker-b", 30),
        )
        self.assertEqual(sum(1 for claim in claims if claim is not None), 1)

    async def test_provider_failure_marks_run_failed(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=FailingProvider(),
            storage=storage,
            tool_registry=ToolRegistry(),
        )
        session = await storage.create_session(Session(title="provider-down"))
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="hello"
        )
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "PROVIDER_ERROR")
        self.assertIsNotNone(run.completed_at)


if __name__ == "__main__":
    unittest.main()
