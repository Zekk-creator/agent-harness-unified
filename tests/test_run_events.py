"""异步 run 事件持久化与 replay/SSE 接口。"""

from __future__ import annotations

import asyncio
import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import (
    Message,
    Role,
    RunState,
    RunStatus,
    Session,
    StreamEvent,
)
from agent_harness.core.worker import RunWorker
from agent_harness.core.types import ToolCall
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class TestRunEventStorage(unittest.IsolatedAsyncioTestCase):
    async def test_append_and_list_events(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="events"))
        run = await storage.create_run_with_input(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="hi"),
            None,
        )
        first = await storage.append_run_event(
            StreamEvent(event="run.started", run_id=run.run_id, step=0, data={"x": 1})
        )
        second = await storage.append_run_event(
            StreamEvent(event="step.started", run_id=run.run_id, step=1)
        )
        self.assertEqual((first.seq, second.seq), (1, 2))
        events = await storage.list_run_events(run.run_id, after_seq=1)
        self.assertEqual([event.event for event in events], ["step.started"])
        self.assertEqual(await storage.list_run_events(run.run_id, tenant_id="nope"), [])


class TestWorkerPersistsEvents(unittest.IsolatedAsyncioTestCase):
    async def test_worker_event_log_excludes_token_deltas(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider(
            responses=[ModelResponse(content="hello event", finish_reason="stop")]
        )
        runtime = AgentRuntime(
            provider=provider, storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="worker-events"))
        queued = await runtime.enqueue_run(
            session_id=session.session_id, user_input="go"
        )
        worker = RunWorker(
            runtime, storage, poll_interval=0.01, lease_seconds=30
        )
        await worker.start()
        try:
            deadline = asyncio.get_running_loop().time() + 3
            while asyncio.get_running_loop().time() < deadline:
                run = await storage.get_run(queued.run_id)
                if run is not None and run.status == RunStatus.COMPLETED:
                    break
                await asyncio.sleep(0.01)
            else:
                self.fail("run did not complete")
        finally:
            await worker.stop()

        events = await storage.list_run_events(queued.run_id)
        names = [event.event for event in events]
        self.assertIn("run.started", names)
        self.assertIn("step.started", names)
        self.assertIn("run.completed", names)
        self.assertNotIn("token.delta", names)
        self.assertEqual([event.seq for event in events], list(range(1, len(events) + 1)))


class TestRunEventHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=self.storage,
            provider=MockProvider(),
        )
        self.client = TestClient(create_app(self.container))
        self.session = self.client.post(
            "/v1/sessions", json={"title": "events-api"}
        ).json()

    def test_json_replay_and_sse_stream(self) -> None:
        async def finish_run():
            run = await self.container.runtime.enqueue_run(
                session_id=self.session["session_id"], user_input="go"
            )
            await self.storage.append_run_event(StreamEvent(
                event="run.started", run_id=run.run_id, step=0,
            ))
            run.status = RunStatus.COMPLETED
            run.final_output = "hello event"
            return await self.storage.update_run(run, expected_version=run.version)

        run = asyncio.run(finish_run())
        stored = asyncio.run(self.storage.list_run_events(run.run_id))
        self.assertNotIn("output", stored[-1].data)

        replay = self.client.get(f"/v1/runs/{run.run_id}/events")
        self.assertEqual(replay.status_code, 200, replay.text)
        self.assertEqual(
            [item["event"] for item in replay.json()["events"]],
            ["run.started", "run.completed"],
        )
        self.assertEqual(replay.json()["events"][-1]["data"]["output"], "hello event")
        self.assertEqual(replay.json()["run_status"], "completed")
        after = self.client.get(f"/v1/runs/{run.run_id}/events?after_seq=1")
        self.assertEqual(
            [item["event"] for item in after.json()["events"]], ["run.completed"]
        )

        stream = self.client.get(f"/v1/runs/{run.run_id}/events/stream")
        self.assertEqual(stream.status_code, 200)
        self.assertIn("event: run.started", stream.text)
        self.assertIn("event: run.completed", stream.text)
        self.assertIn("\"output\": \"hello event\"", stream.text)
        self.assertEqual(stream.headers.get("cache-control"), "no-cache")


class TestResumePersistsEvents(unittest.TestCase):
    def test_resume_appends_events_for_async_replay(self) -> None:
        storage = InMemoryStorage()
        provider = MockProvider()
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=storage,
            provider=provider,
        )
        client = TestClient(create_app(container))
        session = client.post(
            "/v1/sessions",
            json={"title": "resume-events", "allowed_tools": ["execute_admin_action"]},
        ).json()
        provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="c_admin",
                        name="execute_admin_action",
                        arguments={"target": "x", "action": "y"},
                    )
                ],
                finish_reason="tool_calls",
            )
        )
        provider.enqueue(ModelResponse(content="done", finish_reason="stop"))
        paused = client.post(
            "/v1/runs",
            json={"session_id": session["session_id"], "input": "go"},
        ).json()
        self.assertEqual(paused["status"], "waiting_approval")

        resumed = client.post(
            f"/v1/runs/{paused['run_id']}/resume",
            json={"approved": True, "reviewer": "reviewer"},
        )
        self.assertEqual(resumed.status_code, 200, resumed.text)
        self.assertEqual(resumed.json()["status"], "completed")

        events = client.get(f"/v1/runs/{paused['run_id']}/events").json()["events"]
        names = [item["event"] for item in events]
        self.assertIn("run.resumed", names)
        self.assertIn("run.completed", names)


if __name__ == "__main__":
    unittest.main()
