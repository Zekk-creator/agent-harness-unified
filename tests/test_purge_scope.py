"""保留期清理的 tenant 过滤不能波及其他租户。"""

from __future__ import annotations

from datetime import timedelta
import unittest

from agent_harness.core.types import IdempotencyRecord, utc_now
from agent_harness.storage.memory import InMemoryStorage


class TestTenantScopedPurge(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.storage = InMemoryStorage()
        self.old = utc_now() - timedelta(days=2)
        self.window = utc_now() - timedelta(days=2)

    async def _seed(self, tenant: str, key: str) -> None:
        await self.storage.create_idempotency_record(
            IdempotencyRecord(
                idempotency_key=key,
                tenant_id=tenant,
                scope="run.create",
                request_hash="hash",
                run_id=f"run-{key}",
                created_at=self.old,
            )
        )
        await self.storage.increment_rate_limit(tenant, self.window)

    async def test_purge_idempotency_only_for_requested_tenant(self) -> None:
        await self._seed("acme", "acme-old")
        await self._seed("other", "other-old")
        await self.storage.create_idempotency_record(
            IdempotencyRecord(
                idempotency_key="acme-fresh",
                tenant_id="acme",
                scope="run.create",
                request_hash="hash",
                run_id="run-fresh",
                created_at=utc_now(),
            )
        )

        removed = await self.storage.purge_idempotency_before(self.old + timedelta(seconds=1), "acme")
        self.assertEqual(removed, 1)
        self.assertIsNone(
            await self.storage.get_idempotency_record("acme", "run.create", "acme-old")
        )
        self.assertIsNotNone(
            await self.storage.get_idempotency_record("other", "run.create", "other-old")
        )
        self.assertIsNotNone(
            await self.storage.get_idempotency_record("acme", "run.create", "acme-fresh")
        )

    async def test_purge_rate_windows_only_for_requested_tenant(self) -> None:
        await self._seed("acme", "acme-old")
        await self._seed("other", "other-old")
        self.assertIn(("acme", self.window), self.storage._rate_windows)
        self.assertIn(("other", self.window), self.storage._rate_windows)

        removed = await self.storage.purge_rate_limit_windows_before(
            self.old + timedelta(seconds=1), "acme"
        )
        self.assertEqual(removed, 1)
        self.assertNotIn(("acme", self.window), self.storage._rate_windows)
        self.assertIn(("other", self.window), self.storage._rate_windows)


if __name__ == "__main__":
    unittest.main()
