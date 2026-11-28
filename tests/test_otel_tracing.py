"""OpenTelemetry span bridge 与 HTTP traceparent 传播测试。"""

from __future__ import annotations

import os
import threading
import unittest
from unittest.mock import patch
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx

from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

from agent_harness.config import HarnessSettings, OTelSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.otel import setup_otel
from agent_harness.core.types import Session, ToolCall, Usage
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolRegistry


class TestOTelTracing(unittest.IsolatedAsyncioTestCase):
    async def test_engine_spans_are_exported(self) -> None:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        tracer = provider.get_tracer("test")

        storage = InMemoryStorage()
        mock_provider = MockProvider()
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        runtime = AgentRuntime(
            provider=mock_provider,
            storage=storage,
            tool_registry=registry,
            otel_tracer=tracer,
        )
        session = await storage.create_session(
            Session(title="otel", allowed_tools=["calculator"])
        )
        mock_provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="c1",
                        name="calculator",
                        arguments={"expression": "2+2"},
                    )
                ],
                usage=Usage(total_tokens=10),
                finish_reason="tool_calls",
            )
        )
        mock_provider.enqueue(
            ModelResponse(
                content="4", usage=Usage(total_tokens=3), finish_reason="stop"
            )
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="calc"
        )
        self.assertEqual(run.final_output, "4")

        spans = exporter.get_finished_spans()
        names = {span.name for span in spans}
        self.assertIn("agent.run", names)
        self.assertTrue(any(name.startswith("llm.step") for name in names))
        self.assertIn("tool.calculator", names)
        run_span = next(span for span in spans if span.name == "agent.run")
        self.assertEqual(run_span.attributes["harness.run_id"], run.run_id)
        self.assertEqual(run_span.attributes["harness.span.status"], "ok")
        tool_span = next(span for span in spans if span.name == "tool.calculator")
        self.assertEqual(tool_span.attributes["harness.run_id"], run.run_id)
        self.assertIsNotNone(tool_span.parent)
        self.assertGreater(len(spans), 3)


class TestOTelHTTP(unittest.IsolatedAsyncioTestCase):
    def test_traceparent_is_extracted(self) -> None:
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        tracer = provider.get_tracer("test")
        container = build_container(
            settings=HarnessSettings(storage_backend="memory", provider="mock"),
            storage=InMemoryStorage(),
            provider=MockProvider(),
        )
        container.otel_tracer = tracer
        client = TestClient(create_app(container))

        trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
        span_id = "00f067aa0ba902b7"
        response = client.get(
            "/healthz",
            headers={"traceparent": f"00-{trace_id}-{span_id}-01"},
        )
        self.assertEqual(response.status_code, 200)
        spans = exporter.get_finished_spans()
        http_span = next(span for span in spans if span.name == "GET /healthz")
        self.assertEqual(http_span.context.trace_id, int(trace_id, 16))
        self.assertEqual(
            http_span.attributes["http.status_code"],
            200,
        )


class TestHTTPXInstrumentation(unittest.TestCase):
    def test_outbound_httpx_span(self) -> None:
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *_args) -> None:
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        instrumentor = HTTPXClientInstrumentor()
        instrumentor.uninstrument()
        instrumentor.instrument(tracer_provider=provider)
        try:
            with patch.dict(
                os.environ,
                {"NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost"},
            ):
                with httpx.Client() as client:
                    self.assertEqual(
                        client.get(f"http://127.0.0.1:{server.server_port}/").status_code,
                        200,
                    )
            spans = exporter.get_finished_spans()
            self.assertTrue(any("GET" in span.name or "HTTP" in span.name for span in spans))
        finally:
            instrumentor.uninstrument()
            server.shutdown()
            thread.join(timeout=5)


class TestOTelSetup(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_setup_returns_none(self) -> None:
        self.assertIsNone(setup_otel(OTelSettings(enabled=False)))

    async def test_otlp_http_export(self) -> None:
        captured: list[tuple[str, bytes]] = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                captured.append((self.path, self.rfile.read(length)))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *_args) -> None:
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with patch.dict(
                os.environ,
                {
                    "NO_PROXY": "127.0.0.1,localhost",
                    "no_proxy": "127.0.0.1,localhost",
                },
            ):
                provider = setup_otel(
                    OTelSettings(
                        enabled=True,
                        endpoint=f"http://127.0.0.1:{server.server_port}",
                        sample_ratio=1.0,
                    )
                )
                self.assertIsNotNone(provider)
                tracer = provider.get_tracer("otlp-test")
                with tracer.start_as_current_span("otlp-probe"):
                    pass
                provider.force_flush(timeout_millis=5000)
                provider.shutdown()
        finally:
            server.shutdown()
            thread.join(timeout=5)
        self.assertTrue(any(path == "/v1/traces" for path, _ in captured))
        self.assertTrue(all(len(body) > 0 for _, body in captured))


if __name__ == "__main__":
    unittest.main()
