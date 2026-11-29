"""HTTP 输入长度/数值边界。"""

from __future__ import annotations

import unittest

from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage


class TestInputLimits(unittest.TestCase):
    def setUp(self) -> None:
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=InMemoryStorage(),
            provider=MockProvider(),
        )
        self.client = TestClient(create_app(container))
        self.session = self.client.post(
            "/v1/sessions", json={"title": "limits"}
        ).json()

    def test_oversized_run_input_is_rejected(self) -> None:
        response = self.client.post(
            "/v1/runs",
            json={
                "session_id": self.session["session_id"],
                "input": "x" * 200_001,
            },
        )
        self.assertEqual(response.status_code, 422)

    def test_empty_run_input_and_invalid_temperature_are_rejected(self) -> None:
        for payload in (
            {"session_id": self.session["session_id"], "input": ""},
            {
                "session_id": self.session["session_id"],
                "input": "hi",
                "temperature": 3,
            },
        ):
            response = self.client.post("/v1/runs", json=payload)
            self.assertEqual(response.status_code, 422, payload)

    def test_oversized_body_is_rejected_before_parsing(self) -> None:
        response = self.client.post(
            "/v1/runs",
            content=b"x" * 1_000_001,
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(response.status_code, 413)
        self.assertEqual(response.json()["error"]["code"], "REQUEST_TOO_LARGE")

    def test_chunked_and_missing_length_are_rejected(self) -> None:
        chunked = self.client.post(
            "/v1/sessions",
            content=b'{"title":"x"}',
            headers={
                "Content-Type": "application/json",
                "Transfer-Encoding": "chunked",
            },
        )
        self.assertEqual(chunked.status_code, 411)
        self.assertEqual(chunked.json()["error"]["code"], "LENGTH_REQUIRED")

    def test_oversized_session_fields_and_limit_are_rejected(self) -> None:
        self.assertEqual(
            self.client.post(
                "/v1/sessions", json={"title": "x" * 513}
            ).status_code,
            422,
        )
        self.assertEqual(self.client.get("/v1/sessions?limit=201").status_code, 422)
        self.assertEqual(self.client.get("/v1/sessions?limit=0").status_code, 422)


if __name__ == "__main__":
    unittest.main()
