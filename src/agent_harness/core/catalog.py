"""AgentSpec catalog: static entry-point specs merged with DB-published specs."""

from __future__ import annotations

import logging

from agent_harness.core.errors import AgentSpecError
from agent_harness.core.spec import AgentSpecRegistry
from agent_harness.storage.base import StorageBackend

logger = logging.getLogger("agent_harness.catalog")


class AgentSpecCatalog:
    """Loads the effective catalog for a request.

    Static entry-point specs are the base layer; DB-published active specs are
    merged in created_at order. A static (agent_id, version) wins on collision,
    and invalid DB rows are skipped with a warning instead of taking down the
    whole catalog.
    """

    def __init__(self, static: AgentSpecRegistry, storage: StorageBackend) -> None:
        self.static = static
        self.storage = storage

    async def load(self) -> AgentSpecRegistry:
        registry = AgentSpecRegistry()
        for spec in self.static.list_specs():
            registry.register(spec)
        try:
            records = await self.storage.list_agent_specs()
        except Exception:
            logger.exception(
                "failed to load DB AgentSpec catalog; serving static specs only"
            )
            return registry
        for record in records:
            if registry.contains(record.spec.agent_id, record.spec.version):
                logger.warning(
                    "DB AgentSpec %s@%s shadows a static spec; static wins",
                    record.spec.agent_id,
                    record.spec.version,
                )
                continue
            try:
                registry.register(record.spec)
            except AgentSpecError:
                logger.exception(
                    "skipping invalid DB AgentSpec %s@%s",
                    record.spec.agent_id,
                    record.spec.version,
                )
        return registry
