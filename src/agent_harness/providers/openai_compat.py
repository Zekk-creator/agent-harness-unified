"""Production OpenAI-compatible HTTP/SSE model provider.

Compatible with OpenAI, DeepSeek, Qwen (DashScope), vLLM, Ollama, LiteLLM,
OneAPI, and any endpoint exposing POST /chat/completions.
"""

from __future__ import annotations

import asyncio
import json
import random
from typing import Any, AsyncIterator

import httpx

from agent_harness.core.errors import ProviderError
from agent_harness.core.types import ToolCall, Usage, new_id
from agent_harness.providers.base import ModelChunk, ModelProvider, ModelRequest, ModelResponse

RETRYABLE_STATUS_CODES = {408, 409, 429, 500, 502, 503, 504}


def _parse_arguments(raw: str) -> dict[str, Any]:
    if not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ProviderError("Provider returned malformed tool arguments") from exc
    if not isinstance(parsed, dict):
        raise ProviderError("Provider tool arguments must be a JSON object")
    return parsed


class OpenAICompatProvider(ModelProvider):
    """Async OpenAI-compatible provider with retries, exponential backoff, and SSE tool assembly."""

    def __init__(
        self,
        *,
        base_url: str = "https://api.openai.com/v1",
        api_key: str = "",
        default_model: str = "gpt-4o-mini",
        timeout_seconds: float = 60.0,
        max_retries: int = 3,
        extra_headers: dict[str, str] | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.default_model = default_model
        self.timeout_seconds = timeout_seconds
        self.max_retries = max(0, max_retries)
        self.extra_headers = dict(extra_headers or {})
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
        )

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json", **self.extra_headers}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        return headers

    def _build_payload(self, request: ModelRequest, *, stream: bool) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": request.model or self.default_model,
            "messages": [m.to_openai_dict() for m in request.messages],
            "temperature": request.temperature,
            "stream": stream,
        }
        if request.max_tokens is not None:
            payload["max_tokens"] = request.max_tokens
        if request.tools:
            payload["tools"] = request.tools
            payload["tool_choice"] = "auto"
        if stream:
            payload["stream_options"] = {"include_usage": True}
        if request.extra_body:
            payload.update(request.extra_body)
        return payload

    def _backoff_seconds(self, attempt: int, retry_after: str | None = None) -> float:
        if retry_after:
            try:
                return min(30.0, max(0.1, float(retry_after)))
            except ValueError:
                pass
        base = min(16.0, 0.5 * (2**attempt))
        return base + random.uniform(0.0, 0.25)

    async def generate(self, request: ModelRequest) -> ModelResponse:
        url = f"{self.base_url}/chat/completions"
        payload = self._build_payload(request, stream=False)

        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                resp = await self._client.post(url, headers=self._headers(), json=payload)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    await asyncio.sleep(self._backoff_seconds(attempt))
                    continue
                raise ProviderError(
                    f"OpenAI-compatible request failed after {attempt + 1} attempts: {exc}",
                    retryable=True,
                ) from exc

            if resp.status_code in RETRYABLE_STATUS_CODES:
                retry_after = resp.headers.get("Retry-After")
                if attempt < self.max_retries:
                    await asyncio.sleep(self._backoff_seconds(attempt, retry_after))
                    continue
                raise ProviderError(
                    f"Provider returned HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    retryable=True,
                )

            if resp.status_code >= 400:
                raise ProviderError(
                    f"Provider returned HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    retryable=False,
                )

            data = resp.json()
            return self._parse_response(data, fallback_model=payload["model"])

        raise ProviderError(f"Provider call failed: {last_exc}", retryable=True)

    def _parse_response(self, data: dict[str, Any], *, fallback_model: str) -> ModelResponse:
        choices = data.get("choices") or []
        if not choices:
            raise ProviderError("Provider response contained empty choices")
        choice = choices[0]
        msg = choice.get("message") or {}
        content = msg.get("content") or ""
        raw_calls = msg.get("tool_calls") or []
        tool_calls: list[ToolCall] = []
        for tc in raw_calls:
            fn = tc.get("function") or {}
            tool_calls.append(
                ToolCall(
                    id=str(tc.get("id") or new_id("call")),
                    name=str(fn.get("name") or ""),
                    arguments=_parse_arguments(str(fn.get("arguments") or "")),
                )
            )
        usage_raw = data.get("usage") or {}
        usage = Usage(
            prompt_tokens=int(usage_raw.get("prompt_tokens", 0)),
            completion_tokens=int(usage_raw.get("completion_tokens", 0)),
            total_tokens=int(usage_raw.get("total_tokens", 0)),
        )
        return ModelResponse(
            content=content,
            tool_calls=tool_calls,
            usage=usage,
            model=str(data.get("model") or fallback_model),
            finish_reason=str(choice.get("finish_reason") or "stop"),
            raw_id=data.get("id"),
        )

    async def stream(self, request: ModelRequest) -> AsyncIterator[ModelChunk]:
        """Stream chat completions, retrying only while nothing has been emitted yet.

        一旦已经向调用方 yield 过 token，重试会造成重复输出，因此只对
        连接建立、HTTP 429/5xx、首个 delta 之前的失败做重试。
        """
        last_error: ProviderError | None = None
        for attempt in range(self.max_retries + 1):
            emitted = False
            try:
                async for chunk in self._stream_once(request):
                    emitted = True
                    yield chunk
                return
            except ProviderError as exc:
                last_error = exc
                if emitted or not exc.retryable or attempt >= self.max_retries:
                    raise
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_error = ProviderError(f"Streaming request failed: {exc}", retryable=True)
                if emitted or attempt >= self.max_retries:
                    raise last_error from exc

            await asyncio.sleep(
                self._backoff_seconds(attempt, last_error.retry_after if last_error else None)
            )

        raise last_error or ProviderError("Streaming request failed", retryable=True)

    async def _stream_once(self, request: ModelRequest) -> AsyncIterator[ModelChunk]:
        """Perform a single streaming attempt without retries."""
        url = f"{self.base_url}/chat/completions"
        payload = self._build_payload(request, stream=True)
        model_name = payload["model"]

        # Accumulate partial tool_calls across SSE delta frames keyed by index
        tool_call_buffers: dict[int, dict[str, str]] = {}
        final_finish_reason: str | None = None
        saw_done = False
        saw_choice = False
        final_usage: Usage | None = None

        async with self._client.stream("POST", url, headers=self._headers(), json=payload) as resp:
            if resp.status_code >= 400:
                raise ProviderError(
                    f"Provider stream returned HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    retryable=resp.status_code in RETRYABLE_STATUS_CODES,
                    retry_after=resp.headers.get("Retry-After"),
                )

            async for raw_line in resp.aiter_lines():
                line = raw_line.strip()
                if not line or line.startswith(":"):
                    continue
                if not line.startswith("data:"):
                    continue
                data_str = line[5:].strip()
                if data_str == "[DONE]":
                    saw_done = True
                    break
                try:
                    event = json.loads(data_str)
                except json.JSONDecodeError:
                    continue

                if not isinstance(event, dict) or event.get("error"):
                    raise ProviderError("Provider returned an invalid completion event")

                if event.get("model"):
                    model_name = str(event["model"])

                if event.get("usage"):
                    u = event["usage"]
                    final_usage = Usage(
                        prompt_tokens=int(u.get("prompt_tokens", 0)),
                        completion_tokens=int(u.get("completion_tokens", 0)),
                        total_tokens=int(u.get("total_tokens", 0)),
                    )

                choices = event.get("choices") or []
                if not choices:
                    continue
                saw_choice = True
                choice = choices[0]
                if choice.get("finish_reason"):
                    final_finish_reason = str(choice["finish_reason"])

                delta = choice.get("delta") or {}
                text_delta = delta.get("content") or ""
                if text_delta:
                    yield ModelChunk(delta_content=text_delta, model=model_name)

                for tc_delta in delta.get("tool_calls") or []:
                    idx = int(tc_delta.get("index", 0))
                    buf = tool_call_buffers.setdefault(idx, {"id": "", "name": "", "arguments": ""})
                    if tc_delta.get("id"):
                        buf["id"] = str(tc_delta["id"])
                    fn = tc_delta.get("function") or {}
                    if fn.get("name"):
                        buf["name"] += str(fn["name"])
                    if fn.get("arguments"):
                        buf["arguments"] += str(fn["arguments"])

        if not saw_choice or (final_finish_reason is None and not saw_done):
            raise ProviderError("Provider stream ended before completion", retryable=True)

        if final_finish_reason in {None, "stop", "tool_calls"} and any(
            not buffer["name"] for buffer in tool_call_buffers.values()
        ):
            raise ProviderError("Provider returned an unnamed tool call")
        assembled_calls = [
            ToolCall(
                id=buf["id"] or new_id("call"),
                name=buf["name"],
                arguments=_parse_arguments(buf["arguments"]),
            )
            for _, buf in sorted(tool_call_buffers.items())
            if final_finish_reason in {None, "stop", "tool_calls"}
        ]
        yield ModelChunk(
            tool_calls=assembled_calls,
            usage=final_usage or Usage(),
            finish_reason=final_finish_reason or ("tool_calls" if assembled_calls else "stop"),
            model=model_name,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()
