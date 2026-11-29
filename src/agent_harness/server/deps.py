"""Application dependency container wiring Storage, Provider, Tools, Middlewares, and Runtime."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from agent_harness.config import HarnessSettings, load_settings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.catalog import AgentSpecCatalog
from agent_harness.core.worker import RunWorker
from agent_harness.core.maintenance import MaintenanceService
from agent_harness.core.notifications import WebhookNotifier
from agent_harness.core.otel import get_otel_tracer, setup_otel
from agent_harness.core.spec import AgentSpecRegistry, load_agent_specs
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
from agent_harness.tools.plugins import load_plugin_tools
from agent_harness.tools.registry import ToolRegistry


@dataclass
class HarnessContainer:
    settings: HarnessSettings
    storage: StorageBackend
    provider: ModelProvider
    tool_registry: ToolRegistry
    agent_registry: AgentSpecRegistry
    agent_catalog: AgentSpecCatalog
    runtime: AgentRuntime
    worker: RunWorker | None = None
    maintenance: MaintenanceService | None = None
    otel_provider: Any | None = None
    otel_tracer: Any | None = None

    async def startup(self) -> None:
        logging.getLogger("agent_harness").setLevel(
            getattr(logging, self.settings.log_level, logging.INFO)
        )
        await self.storage.initialize()
        if self.settings.worker_enabled:
            self.worker = RunWorker(
                self.runtime,
                self.storage,
                poll_interval=self.settings.worker_poll_interval,
                lease_seconds=self.settings.worker_lease_seconds,
                max_concurrency=self.settings.worker_concurrency,
                max_attempts=self.settings.worker_max_attempts,
                heartbeat_interval_seconds=(
                    self.settings.worker_heartbeat_interval_seconds
                ),
            )
            await self.worker.start()
        if self.settings.maintenance_enabled:
            self.maintenance = MaintenanceService(
                self.storage,
                interval_seconds=self.settings.maintenance_interval_seconds,
                idempotency_ttl_seconds=self.settings.idempotency_ttl_seconds,
                rate_limit_window_retention_seconds=(
                    self.settings.rate_limit_window_retention_seconds
                ),
                approval_escalation_seconds=(
                    self.settings.runtime.approval_escalation_seconds
                ),
                stale_run_seconds=self.settings.stale_run_seconds,
            )
            await self.maintenance.start()

    async def shutdown(self) -> None:
        if self.worker is not None:
            await self.worker.stop()
            self.worker = None
        if self.maintenance is not None:
            await self.maintenance.stop()
            self.maintenance = None
        await self.runtime.flush_notifications()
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
    agent_registry: AgentSpecRegistry | None = None,
    extra_middlewares: list[Middleware] | None = None,
) -> HarnessContainer:
    """Construct a fully wired HarnessContainer from settings and optional overrides."""
    cfg = settings or load_settings()
    cfg.validate()

    if storage is None:
        if cfg.storage_backend == "memory":
            storage = InMemoryStorage()
        else:
            storage = PostgresStorage(
                dsn=cfg.postgres.dsn,
                app_dsn=cfg.postgres.app_dsn or None,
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
        if cfg.plugins_enabled:
            tool_registry.register_many(load_plugin_tools())

    if not cfg.runtime.docker_tool_sandbox_enabled and any(
        spec.sandbox_image is not None for spec in tool_registry.list_specs()
    ):
        raise ValueError("Docker tool sandbox is disabled but isolated tools are registered")

    if agent_registry is None:
        agent_registry = AgentSpecRegistry()
        agent_registry.register_many(load_agent_specs())
    agent_catalog = AgentSpecCatalog(agent_registry, storage)

    middlewares: list[Middleware] = [PolicyGuardrailMiddleware(), AuditLogMiddleware()]
    if cfg.runtime.enable_pii_redaction:
        middlewares.insert(0, PIIRedactionMiddleware())
    if extra_middlewares:
        middlewares.extend(extra_middlewares)

    otel_provider = setup_otel(cfg.otel)
    otel_tracer = get_otel_tracer() if otel_provider is not None else None
    notifier = (
        WebhookNotifier(
            cfg.notification_webhook_url,
            cfg.notification_webhook_token,
            cfg.notification_timeout_seconds,
        )
        if cfg.notification_webhook_url
        else None
    )
    runtime = AgentRuntime(
        provider=provider,
        storage=storage,
        tool_registry=tool_registry,
        runtime_settings=cfg.runtime,
        middlewares=middlewares,
        otel_tracer=otel_tracer,
        notifier=notifier,
    )
    return HarnessContainer(
        settings=cfg,
        storage=storage,
        provider=provider,
        tool_registry=tool_registry,
        agent_registry=agent_registry,
        agent_catalog=agent_catalog,
        runtime=runtime,
        otel_provider=otel_provider,
        otel_tracer=otel_tracer,
    )
