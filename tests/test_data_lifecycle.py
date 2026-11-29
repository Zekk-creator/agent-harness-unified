"""数据生命周期：消息分页、会话删除级联、保留期清理。"""

from __future__ import annotations

import unittest
from datetime import timedelta

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.types import (
    ApprovalRequest,
    IdempotencyRecord,
    Message,
    RiskLevel,
    Role,
    RunState,
    RunStatus,
    Session,
    ToolInvocation,
    utc_now,
)
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestDataLifecycleStorage(unittest.IsolatedAsyncioTestCase):
    async def test_message_pagination(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="pages"))
        for index in range(25):
            await storage.append_message(
                session.session_id,
                Message(role=Role.USER, content=f"m{index}"),
            )

        first, has_more = await storage.list_messages_page(session.session_id, 10)
        self.assertTrue(has_more)
        self.assertEqual([message.content for message in first], [f"m{i}" for i in range(15, 25)])
        self.assertEqual([message.seq_no for message in first], list(range(16, 26)))

        second, has_more = await storage.list_messages_page(
            session.session_id, 10, first[0].seq_no
        )
        self.assertTrue(has_more)
        self.assertEqual([message.content for message in second], [f"m{i}" for i in range(5, 15)])

        third, has_more = await storage.list_messages_page(
            session.session_id, 10, second[0].seq_no
        )
        self.assertFalse(has_more)
        self.assertEqual([message.content for message in third], [f"m{i}" for i in range(0, 5)])

    async def test_delete_active_session_is_rejected(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="active-delete"))
        await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        from agent_harness.core.errors import ConcurrencyConflictError

        with self.assertRaises(ConcurrencyConflictError):
            await storage.delete_session(session.session_id)
        self.assertIsNotNone(await storage.get_session(session.session_id))

    async def test_delete_session_cascades(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="delete"))
        run = await storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        run.status = RunStatus.COMPLETED
        await storage.update_run(run)
        await storage.append_message(
            session.session_id, Message(role=Role.USER, content="hello"), run_id=run.run_id
        )
        approval = await storage.create_approval(
            ApprovalRequest(
                run_id=run.run_id,
                session_id=session.session_id,
                step=1,
                tool_call_id="call",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
            )
        )
        artifact_id = await storage.save_artifact(session.session_id, run.run_id, "content")
        await storage.begin_tool_invocation(
            ToolInvocation(
                run_id=run.run_id,
                session_id=session.session_id,
                tool_call_id="call",
                tool_name="danger",
                idempotency_key=f"{run.run_id}:call",
            )
        )
        await storage.create_idempotency_record(
            IdempotencyRecord(
                idempotency_key="key",
                tenant_id=session.tenant_id,
                scope="run.create",
                request_hash="hash",
                run_id=run.run_id,
            )
        )

        self.assertTrue(await storage.delete_session(session.session_id))
        self.assertIsNone(await storage.get_session(session.session_id))
        self.assertEqual(await storage.list_messages(session.session_id), [])
        self.assertIsNone(await storage.get_run(run.run_id))
        self.assertIsNone(await storage.get_approval(approval.approval_id))
        self.assertIsNone(
            await storage.read_artifact(artifact_id, session.session_id, 0, 10)
        )
        self.assertIsNone(await storage.get_tool_invocation(run.run_id, "call"))
        self.assertIsNone(
            await storage.get_idempotency_record(
                session.tenant_id, "run.create", "key"
            )
        )

    async def test_purge_old_sessions_and_records(self) -> None:
        storage = InMemoryStorage()
        old_time = utc_now() - timedelta(days=40)
        old_session = await storage.create_session(
            Session(title="old", updated_at=old_time)
        )
        new_session = await storage.create_session(Session(title="new"))
        await storage.create_idempotency_record(
            IdempotencyRecord(
                idempotency_key="old-key",
                tenant_id="default",
                scope="run.create",
                request_hash="hash",
                run_id="run-old",
                created_at=old_time,
            )
        )
        window_old = old_time.replace(minute=0, second=0, microsecond=0)
        window_new = utc_now().replace(minute=0, second=0, microsecond=0)
        await storage.increment_rate_limit("default", window_old)
        await storage.increment_rate_limit("default", window_new)

        cutoff = utc_now() - timedelta(days=30)
        self.assertEqual(await storage.count_sessions_before(cutoff), 1)
        self.assertEqual(await storage.purge_sessions_before(cutoff), 1)
        self.assertIsNone(await storage.get_session(old_session.session_id))
        self.assertIsNotNone(await storage.get_session(new_session.session_id))
        self.assertEqual(await storage.purge_idempotency_before(cutoff), 1)
        self.assertEqual(await storage.purge_rate_limit_windows_before(cutoff), 1)


class TestDataLifecycleAPI(unittest.TestCase):
    def test_pagination_and_delete(self) -> None:
        storage = InMemoryStorage()
        container = build_container(
            settings=HarnessSettings(storage_backend="memory", provider="mock"),
            storage=storage,
        )
        client = TestClient(create_app(container))
        session = client.post("/v1/sessions", json={"title": "api-pages"}).json()
        session_id = session["session_id"]

        async def seed() -> None:
            for index in range(15):
                await storage.append_message(
                    session_id, Message(role=Role.USER, content=f"m{index}")
                )

        import asyncio

        asyncio.run(seed())
        page = client.get(
            f"/v1/sessions/{session_id}/messages", params={"limit": 10}
        ).json()
        self.assertTrue(page["has_more"])
        self.assertEqual(page["next_before_seq"], 6)
        self.assertEqual(page["messages"][0]["content"], "m5")

        old_page = client.get(
            f"/v1/sessions/{session_id}/messages",
            params={"limit": 10, "before_seq": page["next_before_seq"]},
        ).json()
        self.assertFalse(old_page["has_more"])
        self.assertEqual(len(old_page["messages"]), 5)

        deleted = client.delete(f"/v1/sessions/{session_id}")
        self.assertEqual(deleted.status_code, 200)
        self.assertTrue(deleted.json()["deleted"])
        self.assertEqual(client.get(f"/v1/sessions/{session_id}").status_code, 404)


if __name__ == "__main__":
    unittest.main()
