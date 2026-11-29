"""run + 输入消息 + vault 必须原子创建，worker 不会看到半成品 run。"""

from __future__ import annotations

import unittest

from agent_harness.core.errors import ConcurrencyConflictError
from agent_harness.core.types import (
    Message,
    Role,
    RunState,
    RunStatus,
    Session,
)
from agent_harness.storage.memory import InMemoryStorage


class TestAtomicRunInput(unittest.IsolatedAsyncioTestCase):
    async def test_run_message_and_vault_are_created_together(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="atomic"))
        run = RunState(session_id=session.session_id, status=RunStatus.PENDING)
        message = Message(role=Role.USER, content="[PHONE_1]")
        vault = {"forward_map": {"13812345678": "[PHONE_1]"}}

        created = await storage.create_run_with_input(
            run, message, vault, single_active=True
        )
        self.assertEqual(created.run_id, run.run_id)

        messages = await storage.list_messages(session.session_id)
        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0].run_id, run.run_id)
        self.assertEqual(messages[0].content, "[PHONE_1]")
        self.assertEqual(
            (await storage.get_session(session.session_id)).pii_vault, vault
        )

        claimed = await storage.claim_pending_run("worker", 30)
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed.run_id, run.run_id)
        context = await storage.list_run_context_messages(
            session.session_id, run.run_id
        )
        self.assertEqual([item.content for item in context], ["[PHONE_1]"])

    async def test_second_active_run_is_rejected_without_partial_message(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="atomic-active"))
        first = await storage.create_run_with_input(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="first"),
            None,
            single_active=True,
        )
        with self.assertRaises(ConcurrencyConflictError) as raised:
            await storage.create_run_with_input(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                Message(role=Role.USER, content="second"),
                None,
                single_active=True,
            )
        self.assertEqual(raised.exception.code, "SESSION_BUSY")
        messages = await storage.list_messages(session.session_id)
        self.assertEqual([item.content for item in messages], ["first"])
        self.assertIsNotNone(await storage.get_run(first.run_id))


if __name__ == "__main__":
    unittest.main()
