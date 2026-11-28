"""租户配额、限流与每日 token 用量测试。"""

from __future__ import annotations

import asyncio
import unittest
from datetime import date

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.types import ApiKey, TenantQuota, Usage, utc_now
from agent_harness.core.types import ToolCall
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestTenantQuotaStorage(unittest.IsolatedAsyncioTestCase):
    async def test_quota_usage_and_rate_window(self) -> None:
        storage = InMemoryStorage()
        quota = TenantQuota(
            tenant_id="acme",
            max_concurrent_runs=2,
            max_requests_per_minute=10,
            max_tokens_per_day=100,
        )
        saved = await storage.set_tenant_quota(quota)
        self.assertEqual(saved.tenant_id, "acme")
        loaded = await storage.get_tenant_quota("acme")
        self.assertEqual(loaded.max_tokens_per_day, 100)
        self.assertEqual(len(await storage.list_tenant_quotas()), 1)

        window = utc_now().replace(second=0, microsecond=0)
        self.assertEqual(await storage.increment_rate_limit("acme", window), 1)
        self.assertEqual(await storage.increment_rate_limit("acme", window), 2)

        today = date.today()
        usage = await storage.add_tenant_usage(
            "acme", today, runs_delta=1, tokens_delta=42
        )
        self.assertEqual(usage.tokens_used, 42)
        again = await storage.add_tenant_usage(
            "acme", today, runs_delta=1, tokens_delta=8
        )
        self.assertEqual((again.runs_count, again.tokens_used), (2, 50))
        fetched = await storage.get_tenant_usage("acme", today)
        self.assertEqual(fetched.tokens_used, 50)


class TestTenantQuotaHTTP(unittest.TestCase):
    def _setup(self, quota: TenantQuota) -> None:
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        self.raw_key = generate_api_key("acme")
        asyncio.run(
            self.storage.create_api_key(
                ApiKey(
                    tenant_id="acme",
                    name="quota-test",
                    key_hash=hash_api_key(self.raw_key),
                    roles=("ops",),
                )
            )
        )
        asyncio.run(self.storage.set_tenant_quota(quota))
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", auth_required=True
            ),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(container))
        self.headers = {"X-API-Key": self.raw_key}

    def test_request_rate_limit_returns_429(self) -> None:
        self._setup(TenantQuota(tenant_id="acme", max_requests_per_minute=2))
        self.assertEqual(
            self.client.get("/v1/sessions", headers=self.headers).status_code, 200
        )
        self.assertEqual(
            self.client.get("/v1/sessions", headers=self.headers).status_code, 200
        )
        limited = self.client.get("/v1/sessions", headers=self.headers)
        self.assertEqual(limited.status_code, 429)
        self.assertEqual(limited.json()["error"]["code"], "TENANT_RATE_LIMITED")
        self.assertEqual(limited.headers.get("retry-after"), "60")

    def test_concurrent_run_limit_returns_429(self) -> None:
        self._setup(TenantQuota(tenant_id="acme", max_concurrent_runs=1))
        session = self.client.post(
            "/v1/sessions",
            headers=self.headers,
            json={"title": "quota-concurrency", "allowed_tools": ["execute_admin_action"]},
        ).json()
        self.provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="c_admin",
                        name="execute_admin_action",
                        arguments={"target": "cache", "action": "flush"},
                    )
                ],
                finish_reason="tool_calls",
            )
        )
        run = self.client.post(
            "/v1/runs",
            headers=self.headers,
            json={"session_id": session["session_id"], "input": "flush"},
        ).json()
        self.assertEqual(run["status"], "waiting_approval")

        limited = self.client.post(
            "/v1/runs",
            headers=self.headers,
            json={"session_id": session["session_id"], "input": "again"},
        )
        self.assertEqual(limited.status_code, 429)
        self.assertEqual(
            limited.json()["error"]["code"], "TENANT_CONCURRENCY_EXCEEDED"
        )

    def test_daily_token_quota_after_run_usage(self) -> None:
        self._setup(TenantQuota(tenant_id="acme", max_tokens_per_day=5))
        session = self.client.post(
            "/v1/sessions", headers=self.headers, json={"title": "quota-tokens"}
        ).json()
        self.provider.enqueue(
            ModelResponse(
                content="done",
                usage=Usage(total_tokens=10),
                finish_reason="stop",
            )
        )
        run = self.client.post(
            "/v1/runs",
            headers=self.headers,
            json={"session_id": session["session_id"], "input": "hi"},
        ).json()
        self.assertEqual(run["status"], "completed")

        usage = asyncio.run(
            self.storage.get_tenant_usage("acme", utc_now().date())
        )
        self.assertEqual(usage.tokens_used, 10)

        limited = self.client.post(
            "/v1/runs",
            headers=self.headers,
            json={"session_id": session["session_id"], "input": "again"},
        )
        self.assertEqual(limited.status_code, 429)
        self.assertEqual(
            limited.json()["error"]["code"], "TENANT_TOKEN_QUOTA_EXCEEDED"
        )


if __name__ == "__main__":
    unittest.main()
