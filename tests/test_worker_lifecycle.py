"""Worker 生命周期：异常不杀循环、最大尝试次数、并发、失租取消执行。"""

from __future__ import annotations

import asyncio
import unittest

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import Session, RunStatus
from agent_harness.core.worker import RunWorker
from agent_harness.providers.base import (
    ModelChunk,
    ModelProvider,
    ModelRequest,
    ModelResponse,
)
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class FlakyTenantStorage(InMemoryStorage):
    def __init__(self) -> None:
        super().__init__()
        self.fail_tenant_lookup = 1

    async def get_session_tenant(self, session_id: str) -> str | None:
        if self.fail_tenant_lookup:
            self.fail_tenant_lookup -= 1
            raise RuntimeError("transient tenant lookup failure")
        return await super().get_session_tenant(session_id)


class BlockingProvider(ModelProvider):
    default_model = "blocking"

    def __init__(self) -> None:
        self.started = 0
        self.release = asyncio.Event()

    async def generate(self, request: ModelRequest):
        raise AssertionError("not used")

    async def stream(self, request: ModelRequest):
        self.started += 1
        await self.release.wait()
        yield ModelChunk(delta_content="done", finish_reason="stop", model="blocking")


class CancelTrackingProvider(ModelProvider):
    default_model = "cancel"

    def __init__(self) -> None:
        self.cancelled = asyncio.Event()

    async def generate(self, request: ModelRequest):
        raise AssertionError("not used")

    async def stream(self, request: ModelRequest):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise
        yield ModelChunk(delta_content="never", finish_reason="stop", model="cancel")


class TestWorkerLifecycle(unittest.IsolatedAsyncioTestCase):
    async def _wait_status(self, storage, run_id, status, timeout=3.0):
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            run = await storage.get_run(run_id)
            if run is not None and run.status == status:
                return run
            await asyncio.sleep(0.01)
        raise AssertionError(f"run {run_id} did not reach {status}")

    async def test_transient_tenant_lookup_does_not_kill_worker(self) -> None:
        storage = FlakyTenantStorage()
        provider = MockProvider()
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=ToolRegistry()
        )
        first_session = await storage.create_session(Session(title="flaky-first"))
        second_session = await storage.create_session(Session(title="flaky-second"))
        first = await runtime.enqueue_run(
            session_id=first_session.session_id, user_input="first"
        )
        second = await runtime.enqueue_run(
            session_id=second_session.session_id, user_input="second"
        )
        provider.enqueue(ModelResponse(content="second done", finish_reason="stop"))

        worker = RunWorker(
            runtime,
            storage,
            poll_interval=0.01,
            lease_seconds=30,
            max_concurrency=1,
        )
        await worker.start()
        try:
            done = await self._wait_status(storage, second.run_id, RunStatus.COMPLETED)
            self.assertEqual(done.final_output, "second done")
            self.assertTrue(all(not task.done() for task in worker._tasks))
            # The first run's lookup failed; its lease is left to expire.
            self.assertIsNotNone((await storage.get_run(first.run_id)).lease_token)
        finally:
            await worker.stop()

    async def test_max_attempts_fails_poison_run(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="poison"))
        queued = await runtime.enqueue_run(
            session_id=session.session_id, user_input="poison"
        )
        storage._runs[queued.run_id].attempts = 5

        worker = RunWorker(
            runtime,
            storage,
            poll_interval=0.01,
            lease_seconds=30,
            max_concurrency=1,
            max_attempts=5,
        )
        await worker.start()
        try:
            failed = await self._wait_status(storage, queued.run_id, RunStatus.FAILED)
            self.assertEqual(failed.error_code, "MAX_ATTEMPTS")
        finally:
            await worker.stop()

    async def test_worker_concurrency_executes_more_than_one_run(self) -> None:
        storage = InMemoryStorage()
        provider = BlockingProvider()
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=ToolRegistry()
        )
        runs = []
        for index in range(2):
            session = await storage.create_session(Session(title=f"parallel-{index}"))
            runs.append(
                await runtime.enqueue_run(
                    session_id=session.session_id, user_input=f"parallel-{index}"
                )
            )

        worker = RunWorker(
            runtime,
            storage,
            poll_interval=0.01,
            lease_seconds=30,
            max_concurrency=2,
        )
        await worker.start()
        try:
            deadline = asyncio.get_running_loop().time() + 3
            while provider.started < 2 and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.01)
            self.assertEqual(provider.started, 2)
        finally:
            provider.release.set()
            for run in runs:
                await self._wait_status(storage, run.run_id, RunStatus.COMPLETED)
            await worker.stop()

    async def test_lost_lease_cancels_local_execution(self) -> None:
        class LostLeaseStorage(InMemoryStorage):
            async def renew_run_lease(
                self, run_id, worker_id, lease_token, lease_seconds
            ):
                return False

        storage = LostLeaseStorage()
        provider = CancelTrackingProvider()
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="lease-lost"))
        await runtime.enqueue_run(session_id=session.session_id, user_input="hang")

        worker = RunWorker(
            runtime,
            storage,
            poll_interval=0.01,
            lease_seconds=5,
            heartbeat_interval_seconds=0.1,
            max_concurrency=1,
        )
        await worker.start()
        try:
            await asyncio.wait_for(provider.cancelled.wait(), timeout=3.0)
        finally:
            await worker.stop()


if __name__ == "__main__":
    unittest.main()
