"""Run-scoped message provenance and retry context."""

from __future__ import annotations

import unittest

from agent_harness.core.types import Message, Role, Session
from agent_harness.storage.memory import InMemoryStorage


class TestRunContextMessages(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.storage = InMemoryStorage()
        self.session = await self.storage.create_session(Session(title="context"))

    async def append(
        self, role: Role, content: str, run_id: str | None
    ) -> None:
        await self.storage.append_message(
            self.session.session_id,
            Message(role=role, content=content),
            run_id=run_id,
        )

    async def test_context_is_scoped_to_input_snapshot_and_own_run(self) -> None:
        await self.append(Role.USER, "first", "run-1")
        await self.append(Role.ASSISTANT, "a1", "run-1")
        await self.append(Role.USER, "second", "run-2")
        await self.append(Role.ASSISTANT, "a2", "run-2")

        first_input = await self.storage.get_run_input_message(
            self.session.session_id, "run-1"
        )
        self.assertEqual(first_input.content, "first")

        first_context = await self.storage.list_run_context_messages(
            self.session.session_id, "run-1"
        )
        self.assertEqual(
            [m.content for m in first_context],
            ["first", "a1"],
        )

        second_context = await self.storage.list_run_context_messages(
            self.session.session_id, "run-2"
        )
        self.assertEqual(
            [m.content for m in second_context],
            ["first", "a1", "second", "a2"],
        )

    async def test_messages_expose_run_id(self) -> None:
        await self.append(Role.USER, "tagged", "run-9")
        messages = await self.storage.list_messages(self.session.session_id)
        self.assertEqual(messages[0].run_id, "run-9")

    async def test_legacy_messages_without_run_id_fall_back_to_full_history(self) -> None:
        await self.append(Role.USER, "legacy", None)
        await self.append(Role.ASSISTANT, "legacy-answer", None)

        self.assertIsNone(
            await self.storage.get_run_input_message(
                self.session.session_id, "unknown-run"
            )
        )
        context = await self.storage.list_run_context_messages(
            self.session.session_id, "unknown-run"
        )
        self.assertEqual([m.content for m in context], ["legacy", "legacy-answer"])
