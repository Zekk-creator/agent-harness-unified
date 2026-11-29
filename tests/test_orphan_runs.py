"""无 lease 的同步/SSE run 必须能在断连或维护任务中收敛。"""

from __future__ import annotations

from datetime import timedelta
import unittest

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.maintenance import MaintenanceService
from agent_harness.core.types import Message, Role, RunState, RunStatus, Session, utc_now
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class TestOrphanRunCleanup(unittest.IsolatedAsyncioTestCase):
    async def test_client_disconnect_fails_running_run(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="disconnect"))
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        stream = runtime.stream_run(session_id=session.session_id, user_input="slow")
        event = await stream.__anext__()
        self.assertEqual(event.event, "run.started")
        await stream.aclose()

        run = await storage.get_run(event.run_id)
        self.assertIsNotNone(run)
        self.assertEqual(run.status, RunStatus.FAILED)
        self.assertEqual(run.error_code, "RUN_ABORTED")
        self.assertIsNotNone(run.completed_at)

    async def test_stale_running_run_is_failed_by_storage(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="stale"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        # No lease + old update time = orphaned sync/SSE run. Mutate the
        # backend row directly because update_run would refresh updated_at.
        storage._runs[run.run_id].updated_at = utc_now() - timedelta(seconds=600)

        reaped = await storage.fail_stale_runs(utc_now() - timedelta(seconds=60))
        self.assertEqual(reaped, 1)
        loaded = await storage.get_run(run.run_id)
        self.assertEqual(loaded.status, RunStatus.FAILED)
        self.assertEqual(loaded.error_code, "RUN_ORPHANED")

    async def test_maintenance_reaps_stale_runs(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="maintenance"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        storage._runs[run.run_id].updated_at = utc_now() - timedelta(seconds=600)

        service = MaintenanceService(
            storage,
            interval_seconds=60,
            stale_run_seconds=60,
        )
        result = await service.run_once()
        self.assertEqual(result["stale_runs"], 1)
        loaded = await storage.get_run(run.run_id)
        self.assertEqual(loaded.status, RunStatus.FAILED)
        self.assertEqual(loaded.error_code, "RUN_ORPHANED")

    async def test_pending_run_without_input_is_reaped(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="pending-orphan"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.PENDING)
        )
        storage._runs[run.run_id].updated_at = utc_now() - timedelta(seconds=600)
        reaped = await storage.fail_stale_runs(utc_now() - timedelta(seconds=60))
        self.assertEqual(reaped, 1)
        self.assertEqual((await storage.get_run(run.run_id)).error_code, "RUN_ORPHANED")

    async def test_pending_run_with_input_is_not_reaped(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="pending-valid"))
        run = await storage.create_run_with_input(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="hello"),
            None,
        )
        storage._runs[run.run_id].updated_at = utc_now() - timedelta(seconds=600)
        reaped = await storage.fail_stale_runs(utc_now() - timedelta(seconds=60))
        self.assertEqual(reaped, 0)
        self.assertEqual((await storage.get_run(run.run_id)).status, RunStatus.PENDING)

    async def test_terminal_reaper_cannot_be_resurrected(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="no-resurrect"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        storage._runs[run.run_id].updated_at = utc_now() - timedelta(seconds=600)
        await storage.fail_stale_runs(utc_now() - timedelta(seconds=60))
        failed = await storage.get_run(run.run_id)
        failed.status = RunStatus.COMPLETED
        from agent_harness.core.errors import ConcurrencyConflictError

        with self.assertRaises(ConcurrencyConflictError):
            await storage.update_run(failed)

    async def test_touch_run_keeps_a_live_sync_run_alive(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="touch"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        storage._runs[run.run_id].updated_at = utc_now() - timedelta(seconds=600)
        storage._runs[run.run_id].started_at = utc_now() - timedelta(seconds=600)
        self.assertTrue(await storage.touch_run(run.run_id))
        reaped = await storage.fail_stale_runs(utc_now() - timedelta(seconds=60))
        self.assertEqual(reaped, 0)

    async def test_worker_leased_run_is_not_reaped(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="leased"))
        queued = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.PENDING)
        )
        claimed = await storage.claim_pending_run("worker-a", 300)
        self.assertIsNotNone(claimed)
        claimed.updated_at = utc_now() - timedelta(seconds=600)
        await storage.update_run(claimed)

        reaped = await storage.fail_stale_runs(
            utc_now() - timedelta(seconds=60), limit=100
        )
        self.assertEqual(reaped, 0)
        loaded = await storage.get_run(queued.run_id)
        self.assertEqual(loaded.status, RunStatus.RUNNING)


if __name__ == "__main__":
    unittest.main()
