"""Background worker that claims PENDING runs with DB leases and executes them."""

from __future__ import annotations

import asyncio
import logging

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.metrics import METRICS
from agent_harness.core.tenant_context import tenant_context
from agent_harness.core.types import RunState, RunStatus, new_id, utc_now
from agent_harness.storage.base import StorageBackend

logger = logging.getLogger(__name__)

TERMINAL_STATUSES = {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}


class RunWorker:
    def __init__(
        self,
        runtime: AgentRuntime,
        storage: StorageBackend,
        *,
        worker_id: str | None = None,
        poll_interval: float = 0.5,
        lease_seconds: int = 300,
        heartbeat_interval_seconds: float = 0.0,
    ) -> None:
        self.runtime = runtime
        self.storage = storage
        self.worker_id = worker_id or new_id("worker")
        self.poll_interval = poll_interval
        self.lease_seconds = lease_seconds
        self.heartbeat_interval_seconds = (
            heartbeat_interval_seconds
            if heartbeat_interval_seconds > 0
            else max(5.0, lease_seconds / 3.0)
        )
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop.clear()
            self._task = asyncio.create_task(self._loop(), name=self.worker_id)

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await self._task
            self._task = None

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                run_state = await self.storage.claim_pending_run(
                    self.worker_id, self.lease_seconds
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("worker %s failed to claim run", self.worker_id)
                await self._sleep(self.poll_interval)
                continue

            if run_state is None:
                await self._sleep(self.poll_interval)
                continue

            METRICS.inc("harness_worker_claims_total")
            await self._execute(run_state)

    async def _sleep(self, timeout: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass

    async def _execute(self, run_state: RunState) -> None:
        tenant = await self.storage.get_session_tenant(run_state.session_id)
        with tenant_context(tenant):
            heartbeat_task = asyncio.create_task(
                self._heartbeat(run_state.run_id, run_state.lease_token),
                name=f"{self.worker_id}-heartbeat",
            )
            try:
                async for _ in self.runtime.stream_existing_run(
                    run_id=run_state.run_id
                ):
                    pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(
                    "worker %s failed run %s", self.worker_id, run_state.run_id
                )
                try:
                    current = await self.storage.get_run(run_state.run_id)
                    owned = (
                        current is not None
                        and current.lease_owner == self.worker_id
                        and current.lease_token == run_state.lease_token
                    )
                    if owned and current.status not in TERMINAL_STATUSES:
                        current.status = RunStatus.FAILED
                        current.error_code = "WORKER_ERROR"
                        current.error_message = f"{type(exc).__name__}: {exc}"
                        current.completed_at = utc_now()
                        await self.storage.update_run(current)
                    elif not owned:
                        logger.warning(
                            "worker %s lost lease for %s; leaving run to its new owner",
                            self.worker_id,
                            run_state.run_id,
                        )
                except Exception:
                    logger.exception(
                        "worker failed to mark run %s failed", run_state.run_id
                    )
            finally:
                heartbeat_task.cancel()
                try:
                    await heartbeat_task
                except asyncio.CancelledError:
                    pass
                try:
                    if run_state.lease_token is not None:
                        await self.storage.release_run_lease(
                            run_state.run_id,
                            self.worker_id,
                            run_state.lease_token,
                        )
                except Exception:
                    logger.warning(
                        "worker failed to release lease for %s", run_state.run_id
                    )

    async def _heartbeat(self, run_id: str, lease_token: str | None) -> None:
        if lease_token is None:
            logger.warning("worker %s claimed %s without a lease token", self.worker_id, run_id)
            return
        while True:
            await asyncio.sleep(self.heartbeat_interval_seconds)
            try:
                renewed = await self.storage.renew_run_lease(
                    run_id, self.worker_id, lease_token, self.lease_seconds
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("worker %s failed to renew lease for %s", self.worker_id, run_id)
                return
            if not renewed:
                logger.warning("worker %s lost lease for %s", self.worker_id, run_id)
                return
