"""同一会话只允许一个活跃 run，防止会话级 PII/摘要状态被并发覆盖。"""

from __future__ import annotations

import asyncio
import unittest

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.errors import ConcurrencyConflictError
from agent_harness.core.types import RunState, RunStatus, Session
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class TestSingleActiveRunStorage(unittest.IsolatedAsyncioTestCase):
    async def test_active_run_blocks_second_creation(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="single"))
        first = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING),
            single_active=True,
        )
        self.assertEqual(first.status, RunStatus.RUNNING)

        with self.assertRaises(ConcurrencyConflictError) as raised:
            await storage.create_run(
                RunState(session_id=session.session_id, status=RunStatus.RUNNING),
                single_active=True,
            )
        self.assertEqual(raised.exception.code, "SESSION_BUSY")

    async def test_terminal_run_does_not_block_next_run(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="sequential"))
        first = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING),
            single_active=True,
        )
        first.status = RunStatus.COMPLETED
        await storage.update_run(first)

        second = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING),
            single_active=True,
        )
        self.assertNotEqual(first.run_id, second.run_id)

    async def test_concurrent_creation_has_one_winner(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="race"))

        async def create(index: int):
            return await storage.create_run(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                single_active=True,
            )

        results = await asyncio.gather(
            *(create(i) for i in range(5)), return_exceptions=True
        )
        successes = [item for item in results if isinstance(item, RunState)]
        conflicts = [
            item for item in results if isinstance(item, ConcurrencyConflictError)
        ]
        self.assertEqual(len(successes), 1)
        self.assertEqual(len(conflicts), 4)
        self.assertEqual(len(storage._runs), 1)


class TestSingleActiveRunRuntime(unittest.IsolatedAsyncioTestCase):
    async def test_engine_passes_single_active_flag(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="runtime-single"))
        stream = runtime.stream_run(
            session_id=session.session_id, user_input="first"
        )
        first_event = await stream.__anext__()
        self.assertEqual(first_event.event, "run.started")
        try:
            with self.assertRaises(ConcurrencyConflictError) as raised:
                await runtime.run_and_return(
                    session_id=session.session_id, user_input="second"
                )
            self.assertEqual(raised.exception.code, "SESSION_BUSY")
        finally:
            await stream.aclose()


if __name__ == "__main__":
    unittest.main()
