"""可选 CORS：只在配置 HARNESS_CORS_ORIGINS 时放行浏览器来源。"""

from __future__ import annotations

import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestCORS(unittest.TestCase):
    def _client(self, origins: tuple[str, ...]) -> TestClient:
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                cors_origins=origins,
            ),
            storage=InMemoryStorage(),
            provider=MockProvider(),
        )
        return TestClient(create_app(container))

    def test_configured_origin_gets_cors_headers(self) -> None:
        client = self._client(("https://ui.example",))
        response = client.get(
            "/healthz", headers={"Origin": "https://ui.example"}
        )
        self.assertEqual(response.headers.get("access-control-allow-origin"), "https://ui.example")

    def test_preflight_is_not_blocked_by_auth(self) -> None:
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                auth_required=True,
                cors_origins=("https://ui.example",),
            ),
            storage=InMemoryStorage(),
            provider=MockProvider(),
        )
        client = TestClient(create_app(container))
        response = client.options(
            "/v1/sessions",
            headers={
                "Origin": "https://ui.example",
                "Access-Control-Request-Method": "POST",
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.headers.get("access-control-allow-origin"),
            "https://ui.example",
        )

    def test_auth_error_also_carries_cors_headers(self) -> None:
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory",
                provider="mock",
                worker_enabled=False,
                auth_required=True,
                cors_origins=("https://ui.example",),
            ),
            storage=InMemoryStorage(),
            provider=MockProvider(),
        )
        client = TestClient(create_app(container))
        response = client.get(
            "/v1/sessions", headers={"Origin": "https://ui.example"}
        )
        self.assertEqual(response.status_code, 401)
        self.assertEqual(
            response.headers.get("access-control-allow-origin"),
            "https://ui.example",
        )

    def test_unconfigured_origin_is_not_allowed(self) -> None:
        client = self._client(())
        response = client.get(
            "/healthz", headers={"Origin": "https://ui.example"}
        )
        self.assertIsNone(response.headers.get("access-control-allow-origin"))
        self.assertEqual(response.headers.get("x-content-type-options"), "nosniff")


if __name__ == "__main__":
    unittest.main()
