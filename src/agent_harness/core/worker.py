"""Background worker that claims PENDING runs with DB leases and executes them."""

from __future__ import annotations

import asyncio
import logging

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.metrics import METRICS
from agent_harness.core.tenant_context import tenant_context
from agent_harness.core.types import (
    RunState, RunStatus, TERMINAL_RUN_EVENTS, TERMINAL_RUN_STATUSES, new_id, utc_now,
)
from agent_harness.storage.base import StorageBackend

logger = logging.getLogger(__name__)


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
        max_concurrency: int = 1,
        max_attempts: int = 5,
    ) -> None:
        self.runtime = runtime
        self.storage = storage
        self.worker_id = worker_id or new_id("worker")
        self.poll_interval = max(0.01, poll_interval)
        self.lease_seconds = max(1, int(lease_seconds))
        self.max_concurrency = max(1, int(max_concurrency))
        self.max_attempts = max(1, int(max_attempts))
        if heartbeat_interval_seconds > 0:
            self.heartbeat_interval_seconds = max(
                0.1, min(heartbeat_interval_seconds, self.lease_seconds * 0.8)
            )
        else:
            # Must stay well below the lease; max(5, lease/3) would renew after
            # the lease already expired for lease_seconds < 15.
            self.heartbeat_interval_seconds = max(
                0.1, min(self.lease_seconds / 3.0, 60.0)
            )
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        active = [task for task in self._tasks if not task.done()]
        if active:
            return
        self._stop.clear()
        self._tasks = [
            asyncio.create_task(self._loop(), name=f"{self.worker_id}-{index}")
            for index in range(self.max_concurrency)
        ]

    async def stop(self) -> None:
        self._stop.set()
        tasks = list(self._tasks)
        self._tasks = []
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException) and not isinstance(
                    result, asyncio.CancelledError
                ):
                    logger.error("worker task stopped with error: %r", result)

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
            try:
                await self._execute(run_state)
            except asyncio.CancelledError:
                raise
            except Exception:
                # A single poisoned run must never terminate the claim loop.
                logger.exception(
                    "worker %s failed to execute run %s",
                    self.worker_id,
                    run_state.run_id,
                )
                await self._sleep(self.poll_interval)

    async def _sleep(self, timeout: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass

    async def _execute(self, run_state: RunState) -> None:
        try:
            tenant = await self.storage.get_session_tenant(run_state.session_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "worker %s could not resolve tenant for run %s; lease will expire",
                self.worker_id,
                run_state.run_id,
            )
            return

        with tenant_context(tenant):
            if run_state.attempts > self.max_attempts:
                await self._mark_failed_if_owned(
                    run_state,
                    code="MAX_ATTEMPTS",
                    message=(
                        f"Run exceeded max attempts ({self.max_attempts}); "
                        "check the worker/provider logs"
                    ),
                )
                await self._release_lease(run_state)
                return

            lease_lost = asyncio.Event()
            heartbeat_task = asyncio.create_task(
                self._heartbeat(run_state.run_id, run_state.lease_token, lease_lost),
                name=f"{self.worker_id}-heartbeat",
            )
            execution_task = asyncio.create_task(
                self._consume(run_state),
                name=f"{self.worker_id}-exec-{run_state.run_id}",
            )
            lease_lost_task = asyncio.create_task(
                lease_lost.wait(),
                name=f"{self.worker_id}-lease-{run_state.run_id}",
            )
            try:
                done, _ = await asyncio.wait(
                    {execution_task, lease_lost_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if lease_lost_task in done and not execution_task.done():
                    logger.warning(
                        "worker %s lost lease for %s; cancelling local execution",
                        self.worker_id,
                        run_state.run_id,
                    )
                    execution_task.cancel()
                    try:
                        await execution_task
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        logger.exception(
                            "worker %s execution failed after lease loss for %s",
                            self.worker_id,
                            run_state.run_id,
                        )
                elif execution_task.done():
                    try:
                        execution_task.result()
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception(
                            "worker %s failed run %s",
                            self.worker_id,
                            run_state.run_id,
                        )
                        await self._mark_failed_if_owned(
                            run_state,
                            code="WORKER_ERROR",
                            message="Worker could not complete the run",
                        )
            except asyncio.CancelledError:
                execution_task.cancel()
                try:
                    await execution_task
                except (asyncio.CancelledError, Exception):
                    pass
                raise
            finally:
                heartbeat_task.cancel()
                lease_lost_task.cancel()
                await asyncio.gather(
                    heartbeat_task, lease_lost_task, return_exceptions=True
                )
                await self._release_lease(run_state)

    async def _consume(self, run: RunState) -> None:
        if run.status == RunStatus.WAITING_APPROVAL:
            events = self.runtime.stream_resume_run(
                run_id=run.run_id, worker_lease_token=run.lease_token
            )
        else:
            events = self.runtime.stream_existing_run(
                run_id=run.run_id, worker_lease_token=run.lease_token
            )
        async for event in events:
            # Token deltas are high-volume and not persisted; lifecycle/tool
            # events are durably replayed by GET /v1/runs/{id}/events[/stream].
            if event.event == "token.delta" or event.event in TERMINAL_RUN_EVENTS:
                continue
            try:
                await self.storage.append_run_event(event)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "worker %s failed to persist event %s for run %s",
                    self.worker_id,
                    event.event,
                    run.run_id,
                    exc_info=True,
                )

    async def _mark_failed_if_owned(
        self, run_state: RunState, *, code: str, message: str
    ) -> None:
        try:
            current = await self.storage.get_run(run_state.run_id)
            owned = (
                current is not None
                and current.lease_owner == self.worker_id
                and current.lease_token == run_state.lease_token
            )
            if owned and current.status not in TERMINAL_RUN_STATUSES:
                current.status = RunStatus.FAILED
                current.error_code = code
                current.error_message = message
                current.completed_at = utc_now()
                await self.storage.update_run(current, expected_version=current.version)
            elif current is not None and not owned:
                logger.warning(
                    "worker %s lost lease for %s; leaving run to its new owner",
                    self.worker_id,
                    run_state.run_id,
                )
        except Exception:
            logger.exception(
                "worker failed to mark run %s failed", run_state.run_id
            )

    async def _release_lease(self, run_state: RunState) -> None:
        if run_state.lease_token is None:
            return
        try:
            current = await self.storage.get_run(run_state.run_id)
            if current is not None and (
                current.status == RunStatus.RUNNING
                or (
                    current.status == RunStatus.WAITING_APPROVAL
                    and current.resume_in_worker
                    and current.pending_approval_id == run_state.pending_approval_id
                )
            ):
                return
            await self.storage.release_run_lease(
                run_state.run_id,
                self.worker_id,
                run_state.lease_token,
            )
        except Exception:
            logger.warning(
                "worker failed to release lease for %s", run_state.run_id
            )

    async def _heartbeat(
        self, run_id: str, lease_token: str | None, lease_lost: asyncio.Event
    ) -> None:
        if lease_token is None:
            logger.warning(
                "worker %s claimed %s without a lease token", self.worker_id, run_id
            )
            lease_lost.set()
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
                # Transient DB errors must not be treated as lease loss; retry
                # on the next interval while the DB lease is still valid.
                logger.exception(
                    "worker %s failed to renew lease for %s", self.worker_id, run_id
                )
                continue
            if not renewed:
                logger.warning("worker %s lost lease for %s", self.worker_id, run_id)
                lease_lost.set()
                return
