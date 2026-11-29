"""护栏输入校验必须在落库/入队之前，且不能因历史消息把会话砖化。"""

from __future__ import annotations

import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.middleware import PolicyGuardrailMiddleware
from agent_harness.core.types import Message, Role, RunStatus, Session
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry

DANGEROUS = "Please run DROP DATABASE production;"
BENIGN = "hello, benign question"


class TestGuardrailSessionSafetyHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))
        self.session = self.client.post("/v1/sessions", json={"title": "guardrail"}).json()

    def _assert_not_persisted(self) -> None:
        self.assertEqual(
            self.client.get(
                f"/v1/sessions/{self.session['session_id']}/messages"
            ).json()["messages"],
            [],
        )
        self.assertEqual(self.storage._runs, {})

    def test_sync_run_rejects_before_creating_run_or_message(self) -> None:
        rejected = self.client.post(
            "/v1/runs",
            json={"session_id": self.session["session_id"], "input": DANGEROUS},
        )
        self.assertEqual(rejected.status_code, 403)
        self.assertEqual(rejected.json()["error"]["code"], "GUARDRAIL_VIOLATION")
        self._assert_not_persisted()

        # 同一会话的后续正常输入必须仍然可以执行。
        allowed = self.client.post(
            "/v1/runs",
            json={"session_id": self.session["session_id"], "input": BENIGN},
        )
        self.assertEqual(allowed.status_code, 200, allowed.text)
        self.assertEqual(allowed.json()["status"], "completed")

    def test_stream_and_async_reject_before_entering_the_generator(self) -> None:
        stream_rejected = self.client.post(
            "/v1/runs/stream",
            json={"session_id": self.session["session_id"], "input": DANGEROUS},
        )
        self.assertEqual(stream_rejected.status_code, 403)
        self.assertEqual(
            stream_rejected.json()["error"]["code"], "GUARDRAIL_VIOLATION"
        )

        async_rejected = self.client.post(
            "/v1/runs/async",
            json={"session_id": self.session["session_id"], "input": DANGEROUS},
        )
        self.assertEqual(async_rejected.status_code, 403)
        self.assertEqual(
            async_rejected.json()["error"]["code"], "GUARDRAIL_VIOLATION"
        )
        self._assert_not_persisted()


class TestGuardrailHistoricalMessagesAreIgnored(unittest.IsolatedAsyncioTestCase):
    async def test_old_run_message_cannot_brick_later_runs(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=ToolRegistry(),
            middlewares=[PolicyGuardrailMiddleware()],
        )
        session = await storage.create_session(Session(title="legacy-history"))

        # 模拟旧版本已经落库的危险历史消息（不属于当前 run）。
        await storage.append_message(
            session.session_id,
            Message(role=Role.USER, content=DANGEROUS),
            run_id="run_old",
        )

        current = await runtime.run_and_return(
            session_id=session.session_id,
            user_input=BENIGN,
        )
        self.assertEqual(current.status, RunStatus.COMPLETED, current.error_message)

    async def test_direct_engine_rejects_without_persisting(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(),
            storage=storage,
            tool_registry=ToolRegistry(),
            middlewares=[PolicyGuardrailMiddleware()],
        )
        session = await storage.create_session(Session(title="direct"))

        from agent_harness.core.errors import GuardrailViolationError

        with self.assertRaises(GuardrailViolationError):
            await runtime.run_and_return(
                session_id=session.session_id,
                user_input=DANGEROUS,
            )

        self.assertEqual(await storage.list_messages(session.session_id), [])
        self.assertEqual(list(storage._runs.values()), [])

        allowed = await runtime.run_and_return(
            session_id=session.session_id,
            user_input=BENIGN,
        )
        self.assertEqual(allowed.status, RunStatus.COMPLETED)


if __name__ == "__main__":
    unittest.main()
