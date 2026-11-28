"""Application dependency container wiring Storage, Provider, Tools, Middlewares, and Runtime."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agent_harness.config import HarnessSettings, load_settings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.worker import RunWorker
from agent_harness.core.otel import get_otel_tracer, setup_otel
from agent_harness.core.middleware import (
    AuditLogMiddleware,
    Middleware,
    PIIRedactionMiddleware,
    PolicyGuardrailMiddleware,
)
from agent_harness.providers.base import ModelProvider
from agent_harness.providers.mock import MockProvider
from agent_harness.providers.openai_compat import OpenAICompatProvider
from agent_harness.storage.base import StorageBackend
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.storage.postgres import PostgresStorage
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolRegistry


@dataclass
class HarnessContainer:
    settings: HarnessSettings
    storage: StorageBackend
    provider: ModelProvider
    tool_registry: ToolRegistry
    runtime: AgentRuntime
    worker: RunWorker | None = None
    otel_provider: Any | None = None
    otel_tracer: Any | None = None

    async def startup(self) -> None:
        await self.storage.initialize()
        if self.settings.worker_enabled:
            self.worker = RunWorker(
                self.runtime,
                self.storage,
                poll_interval=self.settings.worker_poll_interval,
                lease_seconds=self.settings.worker_lease_seconds,
            )
            await self.worker.start()

    async def shutdown(self) -> None:
        if self.worker is not None:
            await self.worker.stop()
            self.worker = None
        if self.otel_provider is not None:
            self.otel_provider.shutdown()
            self.otel_provider = None
        await self.provider.aclose()
        await self.storage.close()


def build_container(
    settings: HarnessSettings | None = None,
    *,
    storage: StorageBackend | None = None,
    provider: ModelProvider | None = None,
    tool_registry: ToolRegistry | None = None,
    extra_middlewares: list[Middleware] | None = None,
) -> HarnessContainer:
    """Construct a fully wired HarnessContainer from settings and optional overrides."""
    cfg = settings or load_settings()

    if storage is None:
        if cfg.storage_backend == "memory":
            storage = InMemoryStorage()
        else:
            storage = PostgresStorage(
                dsn=cfg.postgres.dsn,
                min_pool_size=cfg.postgres.min_pool_size,
                max_pool_size=cfg.postgres.max_pool_size,
                command_timeout=cfg.postgres.command_timeout_seconds,
            )

    if provider is None:
        if cfg.provider == "mock":
            provider = MockProvider(default_model=cfg.openai.model)
        else:
            provider = OpenAICompatProvider(
                base_url=cfg.openai.base_url,
                api_key=cfg.openai.api_key,
                default_model=cfg.openai.model,
                timeout_seconds=cfg.openai.timeout_seconds,
                max_retries=cfg.openai.max_retries,
                extra_headers=cfg.openai.extra_headers,
            )

    if tool_registry is None:
        tool_registry = ToolRegistry()
        tool_registry.register_many(create_default_tools())

    middlewares: list[Middleware] = [PolicyGuardrailMiddleware(), AuditLogMiddleware()]
    if cfg.runtime.enable_pii_redaction:
        middlewares.insert(0, PIIRedactionMiddleware())
    if extra_middlewares:
        middlewares.extend(extra_middlewares)

    otel_provider = setup_otel(cfg.otel)
    otel_tracer = get_otel_tracer() if otel_provider is not None else None
    runtime = AgentRuntime(
        provider=provider,
        storage=storage,
        tool_registry=tool_registry,
        runtime_settings=cfg.runtime,
        middlewares=middlewares,
        otel_tracer=otel_tracer,
    )
    return HarnessContainer(
        settings=cfg,
        storage=storage,
        provider=provider,
        tool_registry=tool_registry,
        runtime=runtime,
        otel_provider=otel_provider,
        otel_tracer=otel_tracer,
    )
