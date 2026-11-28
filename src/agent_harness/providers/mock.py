"""Deterministic MockProvider for offline testing, demos, and replay."""

from __future__ import annotations

from collections import deque
from typing import AsyncIterator

from agent_harness.core.types import Usage
from agent_harness.providers.base import ModelChunk, ModelProvider, ModelRequest, ModelResponse


class MockProvider(ModelProvider):
    """Scripted provider that replays queued ModelResponse objects or echoes prompts."""

    def __init__(
        self,
        responses: list[ModelResponse] | None = None,
        *,
        default_model: str = "mock-gpt-4o-mini",
    ) -> None:
        self.default_model = default_model
        self._queue: deque[ModelResponse] = deque(responses or [])
        self.recorded_requests: list[ModelRequest] = []

    def enqueue(self, response: ModelResponse) -> None:
        self._queue.append(response)

    async def generate(self, request: ModelRequest) -> ModelResponse:
        self.recorded_requests.append(request)
        if self._queue:
            resp = self._queue.popleft()
            if not resp.model:
                resp.model = request.model or self.default_model
            return resp
        last_user = next(
            (m.content for m in reversed(request.messages) if m.role.value == "user"),
            "",
        )
        return ModelResponse(
            content=f"[mock-response] Received: {last_user}",
            usage=Usage(prompt_tokens=20, completion_tokens=10, total_tokens=30),
            model=request.model or self.default_model,
            finish_reason="stop",
        )

    async def stream(self, request: ModelRequest) -> AsyncIterator[ModelChunk]:
        resp = await self.generate(request)
        if resp.content:
            # Emit content in small chunks to exercise SSE streaming paths
            chunk_size = max(1, len(resp.content) // 3)
            for i in range(0, len(resp.content), chunk_size):
                yield ModelChunk(delta_content=resp.content[i : i + chunk_size], model=resp.model)
        yield ModelChunk(
            tool_calls=resp.tool_calls,
            usage=resp.usage,
            finish_reason=resp.finish_reason,
            model=resp.model,
        )
