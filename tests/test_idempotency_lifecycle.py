"""幂等记录生命周期：in-progress、过期抢占回收、失败清理。"""

from __future__ import annotations

from datetime import timedelta
import hashlib
import json
import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.types import (
    IdempotencyRecord,
    RunState,
    RunStatus,
    utc_now,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestIdempotencyLifecycle(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                idempotency_orphan_seconds=60,
            ),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))
        self.session = self.client.post(
            "/v1/sessions", json={"title": "idem-lifecycle"}
        ).json()

    def _record(self, key: str, *, age_seconds: int, run_id: str = "run_missing"):
        payload = {
            "session_id": self.session["session_id"],
            "input": "hi",
            "model": None,
            "temperature": None,
            "metadata": {},
        }
        request_hash = hashlib.sha256(
            json.dumps(
                payload, sort_keys=True, ensure_ascii=False, default=str
            ).encode()
        ).hexdigest()
        return IdempotencyRecord(
            idempotency_key=key,
            tenant_id=self.session["tenant_id"],
            scope="run.create",
            request_hash=request_hash,
            run_id=run_id,
            created_at=utc_now() - timedelta(seconds=age_seconds),
        )

    def test_fresh_missing_run_is_in_progress_not_404(self) -> None:
        import asyncio

        asyncio.run(
            self.storage.create_idempotency_record(
                self._record("fresh", age_seconds=0)
            )
        )
        response = self.client.post(
            "/v1/runs",
            headers={"Idempotency-Key": "fresh"},
            json={"session_id": self.session["session_id"], "input": "hi"},
        )
        self.assertEqual(response.status_code, 409)
        self.assertEqual(
            response.json()["error"]["code"], "IDEMPOTENCY_IN_PROGRESS"
        )
        self.assertEqual(self.storage._runs, {})

    def test_stale_missing_run_is_reclaimed(self) -> None:
        import asyncio

        asyncio.run(
            self.storage.create_idempotency_record(
                self._record("stale", age_seconds=600, run_id="run_gone")
            )
        )
        self.provider.enqueue(ModelResponse(content="ok", finish_reason="stop"))
        response = self.client.post(
            "/v1/runs",
            headers={"Idempotency-Key": "stale"},
            json={"session_id": self.session["session_id"], "input": "hi"},
        )
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["status"], "completed")
        record = asyncio.run(
            self.storage.get_idempotency_record(
                self.session["tenant_id"], "run.create", "stale"
            )
        )
        self.assertIsNotNone(record)
        self.assertNotEqual(record.run_id, "run_gone")
        self.assertEqual(len(self.storage._runs), 1)


class FailOnceCreateStorage(InMemoryStorage):
    def __init__(self) -> None:
        super().__init__()
        self.fail_create = True

    async def create_run_with_input(
        self,
        run: RunState,
        message,
        vault,
        *,
        single_active: bool = False,
        tenant_concurrency_limit: int = 0,
    ):
        if self.fail_create:
            self.fail_create = False
            raise RuntimeError("db down once")
        return await super().create_run_with_input(
            run,
            message,
            vault,
            single_active=single_active,
            tenant_concurrency_limit=tenant_concurrency_limit,
        )


class TestIdempotencyCleanup(unittest.TestCase):
    def test_failed_creation_does_not_leave_permanent_orphan(self) -> None:
        storage = FailOnceCreateStorage()
        provider = MockProvider()
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=storage,
            provider=provider,
        )
        client = TestClient(create_app(container), raise_server_exceptions=False)
        session = client.post("/v1/sessions", json={"title": "cleanup"}).json()
        headers = {"Idempotency-Key": "cleanup-key"}
        payload = {"session_id": session["session_id"], "input": "hi"}

        first = client.post("/v1/runs", headers=headers, json=payload)
        self.assertEqual(first.status_code, 500)

        provider.enqueue(ModelResponse(content="ok", finish_reason="stop"))
        second = client.post("/v1/runs", headers=headers, json=payload)
        self.assertEqual(second.status_code, 200, second.text)
        self.assertEqual(second.json()["status"], "completed")

        record = __import__("asyncio").run(
            storage.get_idempotency_record(
                session["tenant_id"], "run.create", "cleanup-key"
            )
        )
        self.assertIsNotNone(record)
        self.assertIn(record.run_id, storage._runs)
        self.assertEqual(
            storage._runs[record.run_id].status, RunStatus.COMPLETED
        )


if __name__ == "__main__":
    unittest.main()
