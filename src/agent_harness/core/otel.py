"""OpenTelemetry OTLP setup for Agent Harness."""

from __future__ import annotations

import logging

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_ON, ParentBased, TraceIdRatioBased
from opentelemetry.trace import Tracer

from agent_harness.config import OTelSettings

logger = logging.getLogger(__name__)


def setup_otel(settings: OTelSettings) -> TracerProvider | None:
    if not settings.enabled:
        return None
    try:
        resource = Resource.create(
            {
                "service.name": settings.service_name,
                "service.version": "0.1.0",
                "deployment.environment": "production",
            }
        )
        sampler = (
            ParentBased(ALWAYS_ON)
            if settings.sample_ratio >= 1.0
            else ParentBased(TraceIdRatioBased(max(0.0, settings.sample_ratio)))
        )
        provider = TracerProvider(resource=resource, sampler=sampler)
        endpoint = settings.endpoint.rstrip("/") + "/v1/traces"
        exporter = OTLPSpanExporter(
            endpoint=endpoint,
            timeout=settings.timeout_seconds,
        )
        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        httpx_instrumentor = HTTPXClientInstrumentor()
        if not httpx_instrumentor.is_instrumented_by_opentelemetry:
            httpx_instrumentor.instrument()
        logger.info("OpenTelemetry tracing enabled, exporting to %s", endpoint)
        return provider
    except Exception:
        logger.exception("failed to initialize OpenTelemetry; tracing disabled")
        return None


def get_otel_tracer(name: str = "agent_harness") -> Tracer:
    return trace.get_tracer(name)
