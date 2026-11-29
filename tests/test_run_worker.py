"""后台 worker：PENDING run 抢占、租约释放、异步 API 端到端。"""

from __future__ import annotations

import asyncio
import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.errors import ConcurrencyConflictError
from agent_harness.core.types import RunStatus, Session
from agent_harness.core.worker import RunWorker
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class TestRunWorker(unittest.IsolatedAsyncioTestCase):
    async def _wait_terminal(self, storage, run_id, timeout: float = 3.0):
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            run = await storage.get_run(run_id)
            if run is not None and run.status in {
                RunStatus.COMPLETED,
                RunStatus.FAILED,
                RunStatus.CANCELLED,
            }:
                return run
            await asyncio.sleep(0.02)
        raise AssertionError(f"run '{run_id}' did not reach terminal status")

    async def test_worker_executes_pending_run(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="worker"))
        queued = await runtime.enqueue_run(
            session_id=session.session_id, user_input="hello worker"
        )
        self.assertEqual(queued.status, RunStatus.PENDING)
        provider.enqueue(ModelResponse(content="worker-done", finish_reason="stop"))

        worker = RunWorker(
            runtime, storage, poll_interval=0.01, lease_seconds=30
        )
        await worker.start()
        try:
            finished = await self._wait_terminal(storage, queued.run_id)
        finally:
            await worker.stop()

        self.assertEqual(finished.status, RunStatus.COMPLETED)
        self.assertEqual(finished.final_output, "worker-done")
        self.assertIsNone(finished.lease_owner)
        self.assertIsNone(finished.lease_expires_at)
        self.assertIsNone(finished.lease_token)
        self.assertEqual(finished.attempts, 1)

    async def test_claim_is_exclusive(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="lease"))
        queued = await runtime.enqueue_run(
            session_id=session.session_id, user_input="lease"
        )
        first = await storage.claim_pending_run("worker-a", 30)
        self.assertIsNotNone(first)
        self.assertEqual(first.run_id, queued.run_id)
        self.assertEqual(first.lease_owner, "worker-a")
        self.assertIsNotNone(first.lease_token)
        self.assertIsNone(await storage.claim_pending_run("worker-b", 30))
        await storage.release_run_lease(queued.run_id, "worker-a", first.lease_token)
        loaded = await storage.get_run(queued.run_id)
        self.assertIsNone(loaded.lease_owner)
        self.assertIsNone(loaded.lease_token)

    async def test_stale_worker_cannot_write_after_reclaim(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="fencing"))
        queued = await runtime.enqueue_run(
            session_id=session.session_id, user_input="fencing"
        )
        stale = await storage.claim_pending_run("worker-a", 0)
        self.assertIsNotNone(stale)
        await asyncio.sleep(0.02)
        fresh = await storage.claim_pending_run("worker-b", 30)
        self.assertIsNotNone(fresh)
        self.assertNotEqual(stale.lease_token, fresh.lease_token)

        fresh.current_step = 1
        await storage.update_run(fresh)

        stale.current_step = 99
        with self.assertRaises(ConcurrencyConflictError):
            await storage.update_run(stale)

        await storage.release_run_lease(queued.run_id, "worker-a", stale.lease_token)
        loaded = await storage.get_run(queued.run_id)
        self.assertEqual(loaded.lease_owner, "worker-b")
        self.assertEqual(loaded.current_step, 1)


class TestAsyncRunAPI(unittest.TestCase):
    def test_async_endpoint_enqueues_and_worker_completes(self) -> None:
        provider = MockProvider()
        storage = InMemoryStorage()
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=storage,
            provider=provider,
        )
        client = TestClient(create_app(container))
        session = client.post("/v1/sessions", json={"title": "async"}).json()
        provider.enqueue(ModelResponse(content="async-done", finish_reason="stop"))

        response = client.post(
            "/v1/runs/async",
            json={"session_id": session["session_id"], "input": "async hello"},
        )
        self.assertEqual(response.status_code, 202)
        queued = response.json()
        self.assertEqual(queued["status"], "pending")

        async def drive() -> None:
            worker = RunWorker(
                container.runtime, storage, poll_interval=0.01, lease_seconds=30
            )
            await worker.start()
            try:
                deadline = asyncio.get_running_loop().time() + 3
                while asyncio.get_running_loop().time() < deadline:
                    run = await storage.get_run(queued["run_id"])
                    if run is not None and run.status == RunStatus.COMPLETED:
                        return
                    await asyncio.sleep(0.02)
                raise AssertionError("async run did not complete")
            finally:
                await worker.stop()

        asyncio.run(drive())
        loaded = asyncio.run(storage.get_run(queued["run_id"]))
        self.assertEqual(loaded.status, RunStatus.COMPLETED)
        self.assertEqual(loaded.final_output, "async-done")


class _ExplodingRuntime:
    async def stream_existing_run(self, *, run_id: str, worker_lease_token=None):
        raise RuntimeError("provider exploded")
        yield  # pragma: no cover


class TestStaleWorker(unittest.IsolatedAsyncioTestCase):
    async def test_stale_worker_does_not_mark_new_owners_run_failed(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="lost-lease"))
        queued = await runtime.enqueue_run(
            session_id=session.session_id, user_input="lost lease"
        )
        stale = await storage.claim_pending_run("worker-a", 0)
        self.assertIsNotNone(stale)
        await asyncio.sleep(0.02)
        fresh = await storage.claim_pending_run("worker-b", 30)
        self.assertIsNotNone(fresh)

        worker = RunWorker(_ExplodingRuntime(), storage, worker_id="worker-a")
        await worker._execute(stale)

        loaded = await storage.get_run(queued.run_id)
        self.assertEqual(loaded.status, RunStatus.RUNNING)
        self.assertEqual(loaded.lease_owner, "worker-b")
        self.assertEqual(loaded.lease_token, fresh.lease_token)
        self.assertIsNone(loaded.error_code)


if __name__ == "__main__":
    unittest.main()
