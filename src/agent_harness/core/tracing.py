"""Observability and structured span tracing for Agent Harness runs."""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from opentelemetry import context as otel_context
from opentelemetry import trace as otel_trace
from opentelemetry.trace import Status, StatusCode

from agent_harness.core.types import TraceSpan, new_id
from agent_harness.storage.base import StorageBackend

logger = logging.getLogger("agent_harness.tracing")


class Tracer:
    """Records hierarchical execution spans and persists them to StorageBackend."""

    def __init__(self, storage: StorageBackend, otel_tracer: Any | None = None) -> None:
        self._storage = storage
        self._otel_tracer = otel_tracer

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
        otel_span = None
        otel_token = None
        if self._otel_tracer is not None:
            otel_attributes: dict[str, Any] = {
                "harness.trace_id": trace_id,
                "harness.span_id": span.span_id,
                "harness.parent_span_id": parent_span_id or "",
                "harness.run_id": run_id,
                "harness.span.kind": kind,
            }
            for key, value in (attributes or {}).items():
                converted = self._otel_attr(value)
                if converted is not None:
                    otel_attributes[key] = converted
            otel_span = self._otel_tracer.start_span(name=name, attributes=otel_attributes)
            otel_token = otel_context.attach(otel_trace.set_span_in_context(otel_span))

        try:
            try:
                yield span
            except Exception as exc:
                span.finish(
                    status="error",
                    attributes={"error.type": type(exc).__name__, "error.message": str(exc)},
                )
                if otel_span is not None:
                    otel_span.record_exception(exc)
                    otel_span.set_status(Status(StatusCode.ERROR, str(exc)))
                await self._persist(span)
                raise
            else:
                if span.ended_at is None:
                    span.finish(status="ok")
                await self._persist(span)
        finally:
            if otel_span is not None:
                otel_span.set_attribute("harness.span.status", span.status)
                if span.duration_ms is not None:
                    otel_span.set_attribute("harness.duration_ms", span.duration_ms)
                if span.status != "error":
                    otel_span.set_status(Status(StatusCode.OK))
                otel_span.end()
            if otel_token is not None:
                otel_context.detach(otel_token)

    async def _persist(self, span: TraceSpan) -> None:
        """Tracing is observability, not a run precondition."""
        try:
            await self._storage.save_trace_span(span)
        except Exception:
            logger.warning(
                "failed to persist trace span %s for run %s",
                span.span_id,
                span.run_id,
                exc_info=True,
            )

    @staticmethod
    def _otel_attr(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, (str, bool, int, float)):
            return value
        return json.dumps(value, ensure_ascii=False, default=str)
