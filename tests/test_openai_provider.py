"""Tests for OpenAICompatProvider JSON parsing, 429 retry, and SSE streaming tool_calls assembly."""

from __future__ import annotations

import json
import unittest

import httpx

from agent_harness.core.errors import ProviderError
from agent_harness.core.types import Message, Role
from agent_harness.providers.base import ModelRequest
from agent_harness.providers.openai_compat import OpenAICompatProvider


class TestOpenAICompatProvider(unittest.IsolatedAsyncioTestCase):
    async def test_generate_retries_on_429_and_parses_tool_calls(self) -> None:
        call_count = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            call_count["n"] += 1
            if call_count["n"] == 1:
                return httpx.Response(429, headers={"Retry-After": "0.01"}, json={"error": "rate_limit"})
            return httpx.Response(
                200,
                json={
                    "id": "chatcmpl-123",
                    "model": "deepseek-chat",
                    "choices": [
                        {
                            "index": 0,
                            "finish_reason": "tool_calls",
                            "message": {
                                "role": "assistant",
                                "content": "",
                                "tool_calls": [
                                    {
                                        "id": "call_abc",
                                        "type": "function",
                                        "function": {
                                            "name": "calculator",
                                            "arguments": json.dumps({"expression": "2+2"}),
                                        },
                                    }
                                ],
                            },
                        }
                    ],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20},
                },
            )

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAICompatProvider(
            base_url="https://api.example.com/v1",
            api_key="sk-test",
            default_model="deepseek-chat",
            max_retries=2,
            http_client=client,
        )
        try:
            resp = await provider.generate(
                ModelRequest(messages=[Message(role=Role.USER, content="2+2?")])
            )
            self.assertEqual(call_count["n"], 2)
            self.assertEqual(resp.model, "deepseek-chat")
            self.assertEqual(len(resp.tool_calls), 1)
            self.assertEqual(resp.tool_calls[0].name, "calculator")
            self.assertEqual(resp.tool_calls[0].arguments, {"expression": "2+2"})
            self.assertEqual(resp.usage.total_tokens, 20)
        finally:
            await client.aclose()

    async def test_stream_assembles_text_and_incremental_tool_call_deltas(self) -> None:
        sse_body = "\n".join(
            [
                'data: {"model":"qwen-plus","choices":[{"delta":{"content":"Hi "},"finish_reason":null}]}',
                'data: {"model":"qwen-plus","choices":[{"delta":{"content":"there!"},"finish_reason":null}]}',
                'data: {"model":"qwen-plus","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"calc","arguments":"{\\"expr\\":"}}]},"finish_reason":null}]}',
                'data: {"model":"qwen-plus","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\\"3*7\\"}"}}]},"finish_reason":"tool_calls"}]}',
                'data: {"model":"qwen-plus","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}',
                "data: [DONE]",
                "",
            ]
        )

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                content=sse_body.encode("utf-8"),
            )

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAICompatProvider(
            base_url="https://dashscope.example.com/compatible-mode/v1",
            api_key="sk-test",
            default_model="qwen-plus",
            http_client=client,
        )
        try:
            deltas: list[str] = []
            assembled_calls = []
            total_tokens = 0
            async for chunk in provider.stream(
                ModelRequest(messages=[Message(role=Role.USER, content="hi")])
            ):
                if chunk.delta_content:
                    deltas.append(chunk.delta_content)
                if chunk.tool_calls:
                    assembled_calls.extend(chunk.tool_calls)
                if chunk.usage:
                    total_tokens += chunk.usage.total_tokens

            self.assertEqual("".join(deltas), "Hi there!")
            self.assertEqual(len(assembled_calls), 1)
            self.assertEqual(assembled_calls[0].id, "call_1")
            self.assertEqual(assembled_calls[0].name, "calc")
            self.assertEqual(assembled_calls[0].arguments, {"expr": "3*7"})
            self.assertEqual(total_tokens, 15)
        finally:
            await client.aclose()


    async def test_stream_rejects_malformed_tool_arguments(self) -> None:
        event = {"choices": [{"finish_reason": "tool_calls", "delta": {
            "tool_calls": [{"index": 0, "function": {"name": "example", "arguments": "{broken"}}],
        }}]}

        def handler(request):
            return httpx.Response(
                200, text=f"data: {json.dumps(event)}\n\ndata: [DONE]\n\n",
                headers={"Content-Type": "text/event-stream"},
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            provider = OpenAICompatProvider(http_client=client, max_retries=0)
            request = ModelRequest(messages=[Message(role=Role.USER, content="test")])
            with self.assertRaisesRegex(ProviderError, "malformed tool arguments"):
                async for _ in provider.stream(request):
                    pass

    async def test_stream_without_completion_marker_rejects_partial_output(self) -> None:
        def handler(request):
            return httpx.Response(
                200,
                text='data: {"choices":[{"delta":{"content":"partial"}}]}\n\n',
                headers={"Content-Type": "text/event-stream"},
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            provider = OpenAICompatProvider(http_client=client, max_retries=0)
            request = ModelRequest(messages=[Message(role=Role.USER, content="test")])
            with self.assertRaisesRegex(ProviderError, "ended before completion"):
                async for _ in provider.stream(request):
                    pass

    async def test_stream_retries_on_429_before_first_token(self) -> None:
        call_count = {"n": 0}
        sse_body = "\n".join(
            [
                'data: {"model":"qwen-plus","choices":[{"delta":{"content":"Hi"},"finish_reason":null}]}',
                "data: [DONE]",
                "",
            ]
        )

        def handler(request: httpx.Request) -> httpx.Response:
            call_count["n"] += 1
            if call_count["n"] == 1:
                return httpx.Response(
                    429,
                    headers={"Retry-After": "0.01"},
                    json={"error": "rate_limit"},
                )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                content=sse_body.encode("utf-8"),
            )

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAICompatProvider(
            base_url="https://api.example.com/v1",
            default_model="qwen-plus",
            max_retries=2,
            http_client=client,
        )
        try:
            chunks = [
                chunk
                async for chunk in provider.stream(
                    ModelRequest(messages=[Message(role=Role.USER, content="hi")])
                )
            ]
        finally:
            await client.aclose()

        self.assertEqual(call_count["n"], 2)
        self.assertEqual("".join(c.delta_content for c in chunks if c.delta_content), "Hi")

    async def test_stream_does_not_retry_non_retryable_4xx(self) -> None:
        call_count = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            call_count["n"] += 1
            return httpx.Response(400, json={"error": "bad request"})

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAICompatProvider(
            base_url="https://api.example.com/v1",
            default_model="qwen-plus",
            max_retries=3,
            http_client=client,
        )
        try:
            with self.assertRaises(ProviderError):
                async for _ in provider.stream(
                    ModelRequest(messages=[Message(role=Role.USER, content="hi")])
                ):
                    pass
        finally:
            await client.aclose()

        self.assertEqual(call_count["n"], 1)


if __name__ == "__main__":
    unittest.main()
