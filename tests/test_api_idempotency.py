"""API 幂等键：同 key 复用、不同 payload 冲突、SSE replay 与存储语义。"""

from __future__ import annotations

import asyncio
import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.tenant_context import current_tenant
from agent_harness.core.types import IdempotencyRecord, TenantQuota
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestIdempotencyStorage(unittest.IsolatedAsyncioTestCase):
    async def test_claim_lookup_delete(self) -> None:
        storage = InMemoryStorage()
        record = IdempotencyRecord(
            idempotency_key="k1",
            tenant_id="acme",
            scope="run.create",
            request_hash="hash",
            run_id="run_1",
        )
        self.assertTrue(await storage.create_idempotency_record(record))
        self.assertFalse(await storage.create_idempotency_record(record))
        loaded = await storage.get_idempotency_record("acme", "run.create", "k1")
        self.assertIsNotNone(loaded)
        self.assertEqual(loaded.run_id, "run_1")
        await storage.delete_idempotency_record("acme", "run.create", "k1")
        self.assertIsNone(
            await storage.get_idempotency_record("acme", "run.create", "k1")
        )


class TestIdempotencyHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        container = build_container(
            settings=HarnessSettings(storage_backend="memory", provider="mock"),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))
        self.session = self.client.post(
            "/v1/sessions", json={"title": "idem"}
        ).json()
        self.headers = {"Idempotency-Key": "create-1"}

    def _run(self, payload: dict, headers: dict | None = None):
        return self.client.post(
            "/v1/runs",
            headers=headers if headers is not None else self.headers,
            json=payload,
        )

    def test_existing_async_run_replays_when_concurrency_quota_is_full(self) -> None:
        asyncio.run(self.storage.set_tenant_quota(TenantQuota(
            tenant_id="default", max_concurrent_runs=1,
        )))
        payload = {"session_id": self.session["session_id"], "input": "go"}
        path = "/v1/runs/async"
        first = self.client.post(path, headers=self.headers, json=payload)
        retry = self.client.post(path, headers=self.headers, json=payload)
        self.assertEqual(first.status_code, 202, first.text)
        self.assertEqual(retry.status_code, 202, retry.text)
        self.assertEqual(first.json()["run_id"], retry.json()["run_id"])

        conflict = self.client.post(path, headers=self.headers, json={**payload, "input": "different"})
        self.assertEqual(conflict.status_code, 409)
        denied = self.client.post(path, headers={"Idempotency-Key": "new-key"}, json=payload)
        self.assertEqual(denied.status_code, 429)
        self.assertIsNone(asyncio.run(
            self.storage.get_idempotency_record("default", "run.create", "new-key")
        ))

    def test_same_key_and_payload_reuses_run(self) -> None:
        self.provider.enqueue(ModelResponse(content="ok", finish_reason="stop"))
        payload = {"session_id": self.session["session_id"], "input": "hello"}

        first = self._run(payload)
        self.assertEqual(first.status_code, 200)
        self.assertEqual(first.json()["status"], "completed")
        run_id = first.json()["run_id"]

        second = self._run(payload)
        self.assertEqual(second.status_code, 200)
        self.assertEqual(second.json()["run_id"], run_id)
        self.assertEqual(second.json()["final_output"], "ok")
        self.assertEqual(len(self.storage._runs), 1)

        conflict = self._run({**payload, "input": "different"})
        self.assertEqual(conflict.status_code, 409)

    def test_stream_replays_terminal_run(self) -> None:
        self.provider.enqueue(ModelResponse(content="stream-ok", finish_reason="stop"))
        payload = {"session_id": self.session["session_id"], "input": "hello"}
        headers = {"Idempotency-Key": "stream-1"}

        first = self.client.post("/v1/runs/stream", headers=headers, json=payload)
        self.assertEqual(first.status_code, 200)
        self.assertIn("run.completed", first.text)
        self.assertIn("stream-ok", first.text)

        replay = self.client.post("/v1/runs/stream", headers=headers, json=payload)
        self.assertEqual(replay.status_code, 200)
        self.assertIn("run.started", replay.text)
        self.assertIn("run.completed", replay.text)
        self.assertIn("idempotent_replay", replay.text)

        # 复用不能再次调用 provider；否则空队列会失败
        self.assertEqual(len(self.provider._queue), 0)

    def test_stream_replay_restores_tenant_context_for_rls(self) -> None:
        seen: list[str | None] = []

        class ContextRecordingStorage(InMemoryStorage):
            async def get_session(self, session_id: str, *, tenant_id=None):
                seen.append(current_tenant())
                return await super().get_session(session_id, tenant_id=tenant_id)

        storage = ContextRecordingStorage()
        provider = MockProvider()
        container = build_container(
            settings=HarnessSettings(storage_backend="memory", provider="mock"),
            storage=storage,
            provider=provider,
        )
        client = TestClient(create_app(container))
        session = client.post(
            "/v1/sessions", json={"title": "rls-replay", "tenant_id": "acme"}
        ).json()
        payload = {"session_id": session["session_id"], "input": "hi"}
        headers = {"Idempotency-Key": "replay-tenant"}
        provider.enqueue(ModelResponse(content="ok", finish_reason="stop"))
        self.assertEqual(
            client.post("/v1/runs/stream", headers=headers, json=payload).status_code,
            200,
        )
        seen.clear()
        replay = client.post("/v1/runs/stream", headers=headers, json=payload)
        self.assertEqual(replay.status_code, 200)
        self.assertIn("idempotent_replay", replay.text)
        self.assertIn("acme", seen)

    def test_different_keys_create_different_runs(self) -> None:
        first_payload = {"session_id": self.session["session_id"], "input": "one"}
        second_payload = {"session_id": self.session["session_id"], "input": "two"}
        self.provider.enqueue(ModelResponse(content="one", finish_reason="stop"))
        first = self._run(first_payload, headers={"Idempotency-Key": "a"})
        self.provider.enqueue(ModelResponse(content="two", finish_reason="stop"))
        second = self._run(second_payload, headers={"Idempotency-Key": "b"})
        self.assertNotEqual(first.json()["run_id"], second.json()["run_id"])


if __name__ == "__main__":
    unittest.main()
