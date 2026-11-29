"""取消标志必须是 sticky 的：stale run 状态写回不能清掉并发取消。"""

from __future__ import annotations

import unittest

from agent_harness.core.types import RunState, RunStatus, Session, utc_now
from agent_harness.storage.memory import InMemoryStorage


class TestCancellationStickiness(unittest.IsolatedAsyncioTestCase):
    async def test_stale_run_update_does_not_clear_cancel_flag(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="cancel-sticky"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        stale = await storage.get_run(run.run_id)
        self.assertFalse(stale.cancel_requested)

        self.assertTrue(await storage.request_run_cancel(run.run_id))
        stale.current_step = 3
        stale.cancel_requested = False
        await storage.update_run(stale)

        loaded = await storage.get_run(run.run_id)
        self.assertTrue(loaded.cancel_requested)
        self.assertEqual(loaded.current_step, 3)

    async def test_cancelled_at_is_not_overwritten_by_stale_write(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="cancelled-at"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.CANCELLED)
        )
        run.cancel_requested = True
        run.cancelled_at = utc_now()
        await storage.update_run(run)
        cancelled_at = (await storage.get_run(run.run_id)).cancelled_at
        self.assertIsNotNone(cancelled_at)

        stale = await storage.get_run(run.run_id)
        stale.cancelled_at = None
        stale.current_step = 9
        await storage.update_run(stale)

        loaded = await storage.get_run(run.run_id)
        self.assertEqual(loaded.cancelled_at, cancelled_at)
        self.assertTrue(loaded.cancel_requested)


if __name__ == "__main__":
    unittest.main()
