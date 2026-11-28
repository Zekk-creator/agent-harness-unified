"""Observability and structured span tracing for Agent Harness runs."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from agent_harness.core.types import TraceSpan, new_id
from agent_harness.storage.base import StorageBackend


class Tracer:
    """Records hierarchical execution spans and persists them to StorageBackend."""

    def __init__(self, storage: StorageBackend) -> None:
        self._storage = storage

    def new_trace_id(self) -> str:
        return new_id("trc")

    @asynccontextmanager
    async def span(
        self,
        *,
        trace_id: str,
        run_id: str,
        name: str,
        kind: str,
        parent_span_id: str | None = None,
        attributes: dict[str, Any] | None = None,
    ) -> AsyncIterator[TraceSpan]:
        span = TraceSpan(
            trace_id=trace_id,
            run_id=run_id,
            parent_span_id=parent_span_id,
            name=name,
            kind=kind,
            attributes=dict(attributes or {}),
        )
        try:
            yield span
        except Exception as exc:
            span.finish(
                status="error",
                attributes={"error.type": type(exc).__name__, "error.message": str(exc)},
            )
            await self._storage.save_trace_span(span)
            raise
        else:
            if span.ended_at is None:
                span.finish(status="ok")
            await self._storage.save_trace_span(span)
