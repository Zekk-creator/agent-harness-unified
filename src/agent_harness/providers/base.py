"""Provider abstraction layer for chat-completion models."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, AsyncIterator

from agent_harness.core.types import Message, ToolCall, Usage


@dataclass
class ModelRequest:
    messages: list[Message]
    tools: list[dict[str, Any]] = field(default_factory=list)
    model: str | None = None
    temperature: float = 0.2
    max_tokens: int | None = None
    extra_body: dict[str, Any] = field(default_factory=dict)


@dataclass
class ModelResponse:
    content: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: Usage = field(default_factory=Usage)
    model: str = ""
    finish_reason: str = "stop"
    raw_id: str | None = None


@dataclass
class ModelChunk:
    delta_content: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: Usage | None = None
    finish_reason: str | None = None
    model: str = ""


class ModelProvider(ABC):
    """Abstract interface implemented by OpenAI-compatible and mock providers."""

    default_model: str = ""

    @abstractmethod
    async def generate(self, request: ModelRequest) -> ModelResponse:
        """Execute a non-streaming chat completion request."""

    @abstractmethod
    async def stream(self, request: ModelRequest) -> AsyncIterator[ModelChunk]:
        """Execute a streaming chat completion request yielding incremental chunks."""
        yield  # pragma: no cover

    async def aclose(self) -> None:
        """Release underlying HTTP pools or resources."""
