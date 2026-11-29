"""Periodic maintenance: idempotency TTL, rate-limit window cleanup, approval expiry."""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from agent_harness.core.types import utc_now
from agent_harness.storage.base import StorageBackend

logger = logging.getLogger(__name__)


class MaintenanceService:
    def __init__(
        self,
        storage: StorageBackend,
        *,
        interval_seconds: int = 60,
        idempotency_ttl_seconds: int = 86400,
        rate_limit_window_retention_seconds: int = 3600,
        approval_escalation_seconds: int = 0,
        stale_run_seconds: int = 900,
    ) -> None:
        self.storage = storage
        self.interval_seconds = max(1, interval_seconds)
        self.idempotency_ttl_seconds = max(0, idempotency_ttl_seconds)
        self.rate_limit_window_retention_seconds = max(
            0, rate_limit_window_retention_seconds
        )
        self.approval_escalation_seconds = max(0, approval_escalation_seconds)
        self.stale_run_seconds = max(0, stale_run_seconds)
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop.clear()
            self._task = asyncio.create_task(self._loop(), name="harness-maintenance")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await self._task
            self._task = None

    async def _loop(self) -> None:
        while not self._stop.is_set():
            await self.run_once()
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.interval_seconds
                )
            except asyncio.TimeoutError:
                pass

    async def run_once(self) -> dict[str, int]:
        now = utc_now()
        idempotency_cutoff = now - timedelta(seconds=self.idempotency_ttl_seconds)
        rate_cutoff = now - timedelta(
            seconds=self.rate_limit_window_retention_seconds
        )
        try:
            idempotency = await self.storage.purge_idempotency_before(
                idempotency_cutoff
            )
            rate_windows = await self.storage.purge_rate_limit_windows_before(
                rate_cutoff
            )
            approvals = await self.storage.expire_pending_approvals(
                now, self.approval_escalation_seconds
            )
            stale_runs = 0
            if self.stale_run_seconds > 0:
                stale_runs = await self.storage.fail_stale_runs(
                    now - timedelta(seconds=self.stale_run_seconds)
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("maintenance run failed")
            return {
                "idempotency": 0,
                "rate_windows": 0,
                "approvals": 0,
                "stale_runs": 0,
            }
        result = {
            "idempotency": idempotency,
            "rate_windows": rate_windows,
            "approvals": approvals,
            "stale_runs": stale_runs,
        }
        if any(result.values()):
            logger.info("maintenance cleaned: %s", result)
        return result
