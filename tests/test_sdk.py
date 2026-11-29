"""Python SDK 的请求头、SSE 解析与错误处理测试。"""

from __future__ import annotations

import unittest

import httpx

from agent_harness.sdk import HarnessAPIError, HarnessClient


class TestSDK(unittest.TestCase):
    def test_session_and_run_headers(self) -> None:
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            if request.url.path == "/v1/sessions":
                return httpx.Response(201, json={"session_id": "s1", "tenant_id": "acme"})
            if request.url.path == "/v1/runs":
                return httpx.Response(200, json={"run_id": "r1", "status": "completed"})
            return httpx.Response(404, json={"error": {"code": "NOT_FOUND", "message": "nope"}})

        transport = httpx.MockTransport(handler)
        client = HarnessClient(
            "http://harness",
            api_key="secret",
            tenant_id="acme",
            user_id="u1",
            user_roles=("ops", "admin"),
            client=httpx.Client(transport=transport),
        )
        session = client.create_session(title="sdk", allowed_tools=["calculator"])
        self.assertEqual(session["session_id"], "s1")
        self.assertEqual(requests[0].headers["x-api-key"], "secret")
        self.assertEqual(requests[0].headers["x-tenant-id"], "acme")
        self.assertEqual(requests[0].headers["x-user-roles"], "ops,admin")

        run = client.create_run("s1", "hi", idempotency_key="idem-1")
        self.assertEqual(run["run_id"], "r1")
        self.assertEqual(requests[1].headers["idempotency-key"], "idem-1")

        with self.assertRaises(HarnessAPIError) as raised:
            client.get_run("missing")
        self.assertEqual(raised.exception.status_code, 404)
        self.assertEqual(raised.exception.code, "NOT_FOUND")

    def test_sse_parsing(self) -> None:
        body = (
            'event: run.started\ndata: {"event":"run.started","run_id":"r1"}\n\n'
            'event: token.delta\ndata: {"event":"token.delta","data":{"delta":"hi"}}\n\n'
            'event: run.completed\ndata: {"event":"run.completed","data":{"output":"hi"}}\n\n'
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200, content=body.encode(), headers={"Content-Type": "text/event-stream"}
            )

        client = HarnessClient(
            "http://harness", client=httpx.Client(transport=httpx.MockTransport(handler))
        )
        events = list(client.stream_run("s1", "hi"))
        self.assertEqual([event["event"] for event in events], ["run.started", "token.delta", "run.completed"])
        self.assertEqual(events[1]["data"]["data"]["delta"], "hi")


if __name__ == "__main__":
    unittest.main()
