"""Prometheus 指标注册表、/metrics 与核心指标埋点测试。"""

from __future__ import annotations

import asyncio
import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.metrics import METRICS, MetricsRegistry
from agent_harness.core.types import ApiKey, TenantQuota, ToolCall, Usage
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestMetricsRegistry(unittest.TestCase):
    def setUp(self) -> None:
        self.metrics = MetricsRegistry()

    def test_counter_and_histogram_render(self) -> None:
        self.metrics.inc("demo_total", {"label": 'a"b'}, 2)
        self.metrics.observe("demo_latency_seconds", 0.02)
        text = self.metrics.render_prometheus()
        self.assertIn("# TYPE demo_total counter", text)
        self.assertIn('demo_total{label="a\\"b"} 2', text)
        self.assertIn("# TYPE demo_latency_seconds histogram", text)
        self.assertIn('demo_latency_seconds_bucket{le="0.005"} 0', text)
        self.assertIn('demo_latency_seconds_bucket{le="0.025"} 1', text)
        self.assertIn("demo_latency_seconds_count 1", text)


class TestMetricsHTTP(unittest.TestCase):
    def setUp(self) -> None:
        METRICS.reset()
        self.storage = InMemoryStorage()
        self.provider = MockProvider()
        self.container = build_container(
            settings=HarnessSettings(storage_backend="memory", provider="mock"),
            storage=self.storage,
            provider=self.provider,
        )
        self.client = TestClient(create_app(self.container))
        self.session = self.client.post("/v1/sessions", json={"title": "metrics"}).json()

    def tearDown(self) -> None:
        METRICS.reset()

    def test_http_metrics_and_metrics_endpoint(self) -> None:
        self.client.get("/healthz")
        self.client.get("/v1/sessions")
        text = self.client.get("/metrics").text
        self.assertIn("harness_http_requests_total", text)
        self.assertIn(
            'harness_http_requests_total{method="GET",path="/healthz",status="200"}',
            text,
        )
        self.assertIn('path="/v1/sessions"', text)
        self.assertIn("harness_http_request_duration_seconds_bucket", text)

    def test_unmatched_paths_do_not_explode_label_cardinality(self) -> None:
        self.client.get("/v1/not-a-real-route/abc")
        self.client.get("/v1/not-a-real-route/def")
        text = self.client.get("/metrics").text
        self.assertIn('path="__unmatched__"', text)
        self.assertNotIn("/v1/not-a-real-route/abc", text)
        self.assertNotIn("/v1/not-a-real-route/def", text)

    def test_run_tool_and_token_metrics(self) -> None:
        self.provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="c_calc",
                        name="calculator",
                        arguments={"expression": "2 + 2"},
                    )
                ],
                usage=Usage(prompt_tokens=10, completion_tokens=2, total_tokens=12),
                finish_reason="tool_calls",
            )
        )
        self.provider.enqueue(
            ModelResponse(
                content="4",
                usage=Usage(prompt_tokens=3, completion_tokens=1, total_tokens=4),
                finish_reason="stop",
            )
        )
        response = self.client.post(
            "/v1/runs",
            json={"session_id": self.session["session_id"], "input": "calc"},
        )
        self.assertEqual(response.status_code, 200)
        text = self.client.get("/metrics").text
        self.assertIn('harness_runs_total{status="completed",tenant="default"} 1', text)
        self.assertIn('harness_tool_calls_total{status="ok",tenant="default",tool="calculator"} 1', text)
        self.assertIn('harness_llm_tokens_total{kind="prompt",tenant="default"} 13', text)
        self.assertIn("harness_run_duration_seconds_count", text)


class TestQuotaMetric(unittest.TestCase):
    def test_quota_rejection_metric(self) -> None:
        METRICS.reset()
        try:
            storage = InMemoryStorage()
            raw = generate_api_key("acme")
            asyncio.run(
                storage.create_api_key(
                    ApiKey(
                        tenant_id="acme",
                        name="metrics",
                        key_hash=hash_api_key(raw),
                    )
                )
            )
            asyncio.run(
                storage.set_tenant_quota(
                    TenantQuota(tenant_id="acme", max_requests_per_minute=1)
                )
            )
            container = build_container(
                settings=HarnessSettings(
                    storage_backend="memory", provider="mock", auth_required=True
                ),
                storage=storage,
            )
            client = TestClient(create_app(container))
            headers = {"X-API-Key": raw}
            client.get("/v1/sessions", headers=headers)
            limited = client.get("/v1/sessions", headers=headers)
            self.assertEqual(limited.status_code, 429)
            text = client.get("/metrics").text
            self.assertIn(
                'harness_quota_rejections_total{reason="rate_limit",tenant="acme"} 1',
                text,
            )
        finally:
            METRICS.reset()


if __name__ == "__main__":
    unittest.main()
