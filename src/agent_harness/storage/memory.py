"""Async-safe InMemoryStorage backend for local development and unit testing."""

from __future__ import annotations

import asyncio
import copy
from datetime import date, datetime, timedelta
from typing import Any

from agent_harness.core.errors import (
    ApprovalExpiredError,
    ConcurrencyConflictError,
    ConflictError,
    NotFoundError,
    TenantQuotaExceededError,
)
from agent_harness.core.types import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
    Checkpoint,
    Message,
    Role,
    RunEvent,
    RunState,
    RunStatus,
    Session,
    StreamEvent,
    TERMINAL_RUN_EVENTS,
    TERMINAL_RUN_STATUSES,
    ApiKey,
    IdempotencyRecord,
    TenantQuota,
    TenantAgentGrant,
    TenantUsage,
    ToolCall,
    ToolInvocation,
    TraceSpan,
    new_id,
    utc_now,
)
from agent_harness.core.spec import StoredAgentSpec
from agent_harness.storage.base import StorageBackend


class InMemoryStorage(StorageBackend):
    """In-memory implementation of StorageBackend with optimistic locking semantics."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._sessions: dict[str, Session] = {}
        self._messages: dict[str, list[Message]] = {}
        self._runs: dict[str, RunState] = {}
        self._checkpoints: dict[str, list[Checkpoint]] = {}
        self._approvals: dict[str, ApprovalRequest] = {}
        self._spans: dict[str, list[TraceSpan]] = {}
        self._run_events: dict[str, list[RunEvent]] = {}
        self._artifacts: dict[tuple[str, str], str] = {}
        self._invocations: dict[tuple[str, str], ToolInvocation] = {}
        self._api_keys: dict[str, ApiKey] = {}
        self._tenant_quotas: dict[str, TenantQuota] = {}
        self._tenant_agents: dict[tuple[str, str], TenantAgentGrant] = {}
        self._agent_specs: dict[tuple[str, str], StoredAgentSpec] = {}
        self._tenant_usage: dict[tuple[str, date], TenantUsage] = {}
        self._rate_windows: dict[tuple[str, datetime], int] = {}
        self._idempotency: dict[tuple[str, str, str], IdempotencyRecord] = {}

    async def create_session(self, session: Session) -> Session:
        async with self._lock:
            stored = copy.deepcopy(session)
            self._sessions[stored.session_id] = stored
            self._messages.setdefault(stored.session_id, [])
            return copy.deepcopy(stored)

    async def get_session_tenant(self, session_id: str) -> str | None:
        async with self._lock:
            session = self._sessions.get(session_id)
            return session.tenant_id if session else None

    async def get_session(
        self, session_id: str, *, tenant_id: str | None = None
    ) -> Session | None:
        async with self._lock:
            sess = self._sessions.get(session_id)
            if sess is None or (tenant_id is not None and sess.tenant_id != tenant_id):
                return None
            return copy.deepcopy(sess)

    async def list_sessions(
        self, *, tenant_id: str | None = None, user_id: str | None = None, limit: int = 50
    ) -> list[Session]:
        async with self._lock:
            items = list(self._sessions.values())
            if tenant_id is not None:
                items = [s for s in items if s.tenant_id == tenant_id]
            if user_id is not None:
                items = [s for s in items if s.user_id == user_id]
            items.sort(key=lambda s: s.updated_at, reverse=True)
            return [copy.deepcopy(s) for s in items[:limit]]

    async def save_session_vault(self, session_id: str, vault: dict[str, Any]) -> None:
        async with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                raise NotFoundError(f"Session '{session_id}' not found")
            session.pii_vault = copy.deepcopy(vault)
            session.updated_at = utc_now()

    async def save_session_metadata(self, session_id: str, metadata: dict[str, Any]) -> None:
        async with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                raise NotFoundError(f"Session '{session_id}' not found")
            session.metadata = copy.deepcopy(metadata)
            session.updated_at = utc_now()

    async def create_api_key(self, api_key: ApiKey) -> ApiKey:
        async with self._lock:
            if any(item.key_hash == api_key.key_hash for item in self._api_keys.values()):
                raise ConflictError("API key already exists", code="API_KEY_EXISTS")
            self._api_keys[api_key.key_id] = copy.deepcopy(api_key)
            return copy.deepcopy(api_key)

    async def get_api_key_by_hash(self, key_hash: str) -> ApiKey | None:
        async with self._lock:
            for item in self._api_keys.values():
                if item.key_hash == key_hash:
                    return copy.deepcopy(item)
        return None

    async def list_api_keys(self, tenant_id: str | None = None) -> list[ApiKey]:
        async with self._lock:
            items = [
                copy.deepcopy(item)
                for item in self._api_keys.values()
                if tenant_id is None or item.tenant_id == tenant_id
            ]
        return sorted(items, key=lambda item: item.created_at, reverse=True)

    async def revoke_api_key(self, key_id: str) -> None:
        async with self._lock:
            existing = self._api_keys.get(key_id)
            if existing is None:
                raise NotFoundError(f"API key '{key_id}' not found")
            existing.active = False

    async def touch_api_key(self, key_id: str) -> None:
        async with self._lock:
            existing = self._api_keys.get(key_id)
            if existing is not None:
                existing.last_used_at = utc_now()

    async def begin_tool_invocation(
        self, invocation: ToolInvocation
    ) -> ToolInvocation | None:
        key = (invocation.run_id, invocation.tool_call_id)
        async with self._lock:
            existing = self._invocations.get(key)
            if existing is not None:
                return copy.deepcopy(existing)
            self._invocations[key] = copy.deepcopy(invocation)
            return None

    async def finish_tool_invocation(
        self, run_id: str, tool_call_id: str, status: str, output: str | None
    ) -> None:
        key = (run_id, tool_call_id)
        async with self._lock:
            existing = self._invocations.get(key)
            if existing is None:
                raise NotFoundError(
                    f"Tool invocation '{run_id}/{tool_call_id}' not found"
                )
            existing.status = status
            existing.output = output
            existing.updated_at = utc_now()

    async def get_tool_invocation(
        self, run_id: str, tool_call_id: str
    ) -> ToolInvocation | None:
        async with self._lock:
            existing = self._invocations.get((run_id, tool_call_id))
            return copy.deepcopy(existing) if existing else None

    async def save_artifact(self, session_id: str, run_id: str, content: str) -> str:
        artifact_id = new_id("art")
        async with self._lock:
            self._artifacts[(session_id, artifact_id)] = content
        return artifact_id

    async def read_artifact(
        self,
        artifact_id: str,
        session_id: str,
        offset: int,
        limit: int,
        *,
        tenant_id: str | None = None,
    ) -> tuple[str, int] | None:
        async with self._lock:
            if tenant_id is not None:
                session = self._sessions.get(session_id)
                if session is None or session.tenant_id != tenant_id:
                    return None
            content = self._artifacts.get((session_id, artifact_id))
        if content is None:
            return None
        total = len(content)
        safe_offset = max(0, min(offset, total))
        safe_limit = max(1, limit)
        return content[safe_offset : safe_offset + safe_limit], total

    async def append_message(
        self, session_id: str, message: Message, *, run_id: str | None = None
    ) -> None:
        async with self._lock:
            if session_id not in self._sessions:
                raise NotFoundError(f"Session '{session_id}' not found")
            stored = copy.deepcopy(message)
            stored.run_id = run_id
            if stored.seq_no is None:
                stored.seq_no = len(self._messages.get(session_id, [])) + 1
            self._messages.setdefault(session_id, []).append(stored)
            self._sessions[session_id].updated_at = utc_now()

    async def list_messages(self, session_id: str) -> list[Message]:
        async with self._lock:
            return [copy.deepcopy(m) for m in self._messages.get(session_id, [])]

    async def get_run_input_message(self, session_id: str, run_id: str) -> Message | None:
        async with self._lock:
            user_messages = [
                item
                for item in self._messages.get(session_id, [])
                if item.run_id == run_id and item.role.value == "user"
            ]
            if not user_messages:
                return None
            message = min(
                user_messages,
                key=lambda item: item.seq_no if item.seq_no is not None else 0,
            )
            return copy.deepcopy(message)

    async def list_run_context_messages(self, session_id: str, run_id: str) -> list[Message]:
        async with self._lock:
            items = self._messages.get(session_id, [])
            user_messages = [
                item
                for item in items
                if item.run_id == run_id and item.role.value == "user"
            ]
            input_message = (
                min(
                    user_messages,
                    key=lambda item: item.seq_no if item.seq_no is not None else 0,
                )
                if user_messages
                else None
            )
            if input_message is None or input_message.seq_no is None:
                selected = items
            else:
                selected = [
                    item
                    for item in items
                    if (item.seq_no is not None and item.seq_no <= input_message.seq_no)
                    or item.run_id == run_id
                ]
            return [copy.deepcopy(item) for item in selected]

    async def list_messages_page(
        self,
        session_id: str,
        limit: int,
        before_seq: int | None = None,
        *,
        tenant_id: str | None = None,
    ) -> tuple[list[Message], bool]:
        async with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                return [], False
            if tenant_id is not None and session.tenant_id != tenant_id:
                return [], False
            items = list(self._messages.get(session_id, []))
            if before_seq is not None:
                items = [
                    item
                    for item in items
                    if item.seq_no is not None and item.seq_no < before_seq
                ]
            has_more = len(items) > limit
            page = items[-limit:] if limit > 0 else []
            return [copy.deepcopy(item) for item in page], has_more

    async def list_sessions_with_vault(
        self, limit: int, after_session_id: str | None = None
    ) -> list[Session]:
        async with self._lock:
            sessions = [
                copy.deepcopy(session)
                for session in self._sessions.values()
                if session.pii_vault
                and (
                    after_session_id is None
                    or session.session_id > after_session_id
                )
            ]
        sessions.sort(key=lambda session: session.session_id)
        return sessions[:limit]

    async def update_session_vault_if(
        self, session_id: str, expected: dict[str, Any], new_vault: dict[str, Any]
    ) -> bool:
        async with self._lock:
            session = self._sessions.get(session_id)
            if session is None or session.pii_vault != expected:
                return False
            session.pii_vault = copy.deepcopy(new_vault)
            session.updated_at = utc_now()
            return True

    async def delete_session(
        self, session_id: str, *, tenant_id: str | None = None
    ) -> bool:
        async with self._lock:
            session = self._sessions.get(session_id)
            if session is None or (tenant_id is not None and session.tenant_id != tenant_id):
                return False
            if self._has_active_runs_locked(session_id):
                raise ConcurrencyConflictError(
                    f"Session '{session_id}' still has active runs",
                    code="SESSION_BUSY",
                )
            return self._delete_session_locked(session_id)

    def _delete_session_locked(self, session_id: str) -> bool:
        if session_id not in self._sessions:
            return False
        run_ids = {
            run.run_id for run in self._runs.values() if run.session_id == session_id
        }
        self._sessions.pop(session_id, None)
        self._messages.pop(session_id, None)
        for run_id in run_ids:
            self._runs.pop(run_id, None)
            self._checkpoints.pop(run_id, None)
            self._spans.pop(run_id, None)
            self._run_events.pop(run_id, None)
        self._approvals = {
            approval_id: approval
            for approval_id, approval in self._approvals.items()
            if approval.session_id != session_id
        }
        self._invocations = {
            key: invocation
            for key, invocation in self._invocations.items()
            if invocation.session_id != session_id
        }
        self._artifacts = {
            key: content
            for key, content in self._artifacts.items()
            if key[0] != session_id
        }
        self._idempotency = {
            key: record
            for key, record in self._idempotency.items()
            if record.run_id not in run_ids
        }
        return True

    async def count_sessions_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._lock:
            return sum(
                1
                for session in self._sessions.values()
                if session.updated_at < cutoff
                and (tenant_id is None or session.tenant_id == tenant_id)
                and not self._has_active_runs_locked(session.session_id)
            )

    async def purge_sessions_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._lock:
            victims = [
                session.session_id
                for session in self._sessions.values()
                if session.updated_at < cutoff
                and (tenant_id is None or session.tenant_id == tenant_id)
                and not self._has_active_runs_locked(session.session_id)
            ]
            for session_id in victims:
                self._delete_session_locked(session_id)
            return len(victims)

    def _has_active_runs_locked(self, session_id: str) -> bool:
        active = {
            RunStatus.PENDING,
            RunStatus.RUNNING,
            RunStatus.WAITING_APPROVAL,
        }
        return any(
            run.session_id == session_id and run.status in active
            for run in self._runs.values()
        )

    async def purge_idempotency_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._lock:
            victims = [
                key
                for key, record in self._idempotency.items()
                if record.created_at < cutoff
                and (tenant_id is None or record.tenant_id == tenant_id)
            ]
            for key in victims:
                self._idempotency.pop(key, None)
            return len(victims)

    async def purge_rate_limit_windows_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._lock:
            victims = [
                key
                for key in self._rate_windows
                if key[1] < cutoff and (tenant_id is None or key[0] == tenant_id)
            ]
            for key in victims:
                self._rate_windows.pop(key, None)
            return len(victims)

    async def create_run(
        self, run: RunState, *, single_active: bool = False
    ) -> RunState:
        async with self._lock:
            if single_active and any(
                item.session_id == run.session_id
                and item.status
                in {
                    RunStatus.PENDING,
                    RunStatus.RUNNING,
                    RunStatus.WAITING_APPROVAL,
                }
                for item in self._runs.values()
            ):
                raise ConcurrencyConflictError(
                    f"Session '{run.session_id}' already has an active run",
                    code="SESSION_BUSY",
                )
            stored = copy.deepcopy(run)
            self._runs[stored.run_id] = stored
            return copy.deepcopy(stored)

    async def create_run_with_input(
        self,
        run: RunState,
        message: Message,
        vault: dict[str, Any] | None,
        *,
        single_active: bool = False,
        tenant_concurrency_limit: int = 0,
    ) -> RunState:
        # The tenant check and the run/message/vault writes share one lock so
        # the business semantics match the PostgreSQL transaction boundary.
        async with self._lock:
            session = self._sessions.get(run.session_id)
            if session is None:
                raise NotFoundError(f"Session '{run.session_id}' not found")
            if tenant_concurrency_limit > 0:
                active_statuses = {
                    RunStatus.PENDING,
                    RunStatus.RUNNING,
                    RunStatus.WAITING_APPROVAL,
                }
                active = 0
                for item in self._runs.values():
                    if item.status not in active_statuses:
                        continue
                    owner = self._sessions.get(item.session_id)
                    if owner is not None and owner.tenant_id == session.tenant_id:
                        active += 1
                if active >= tenant_concurrency_limit:
                    raise TenantQuotaExceededError(
                        "tenant concurrent run quota exceeded",
                        code="TENANT_CONCURRENCY_EXCEEDED",
                        details={
                            "limit": tenant_concurrency_limit,
                            "active": active,
                        },
                    )
            if single_active and any(
                item.session_id == run.session_id
                and item.status
                in {
                    RunStatus.PENDING,
                    RunStatus.RUNNING,
                    RunStatus.WAITING_APPROVAL,
                }
                for item in self._runs.values()
            ):
                raise ConcurrencyConflictError(
                    f"Session '{run.session_id}' already has an active run",
                    code="SESSION_BUSY",
                )
            self._runs[run.run_id] = copy.deepcopy(run)
            stored = copy.deepcopy(message)
            stored.run_id = run.run_id
            if stored.seq_no is None:
                stored.seq_no = len(self._messages.get(run.session_id, [])) + 1
            self._messages.setdefault(run.session_id, []).append(stored)
            if vault is not None:
                session.pii_vault = copy.deepcopy(vault)
            session.updated_at = utc_now()
            return copy.deepcopy(self._runs[run.run_id])

    async def update_run(self, run: RunState, *, expected_version: int | None = None) -> RunState:
        async with self._lock:
            existing = self._runs.get(run.run_id)
            if existing is None:
                raise NotFoundError(f"Run '{run.run_id}' not found")
            if expected_version is not None and existing.version != expected_version:
                raise ConcurrencyConflictError(
                    f"Run '{run.run_id}' version mismatch: expected {expected_version}, got {existing.version}"
                )
            if run.lease_token is not None and existing.lease_token != run.lease_token:
                raise ConcurrencyConflictError(
                    f"Worker lease for run '{run.run_id}' is no longer valid"
                )
            if (
                existing.status
                in {RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED}
                and run.status != existing.status
            ):
                raise ConcurrencyConflictError(
                    f"Run '{run.run_id}' is already terminal "
                    f"({existing.status.value})"
                )
            updated = copy.deepcopy(run)
            updated.lease_owner = existing.lease_owner
            updated.lease_expires_at = existing.lease_expires_at
            updated.lease_token = existing.lease_token
            # Cancellation is sticky: a stale state write must never clear a
            # concurrent operator cancel request.
            updated.cancel_requested = (
                existing.cancel_requested or run.cancel_requested
            )
            updated.cancelled_at = existing.cancelled_at or run.cancelled_at
            updated.attempts = existing.attempts
            updated.version = existing.version + 1
            updated.updated_at = utc_now()
            if updated.status in TERMINAL_RUN_STATUSES:
                self._append_run_event(updated.terminal_event())
            self._runs[updated.run_id] = updated
            return copy.deepcopy(updated)

    async def renew_execution_lock(self, run_id: str, token: str) -> bool:
        async with self._lock:
            run = self._runs.get(run_id)
            if (
                run is None
                or run.execution_token != token
                or run.status
                not in {RunStatus.WAITING_APPROVAL, RunStatus.RUNNING}
            ):
                return False
            run.execution_started_at = utc_now()
            run.updated_at = utc_now()
            return True

    async def touch_run(self, run_id: str) -> bool:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None or run.status != RunStatus.RUNNING:
                return False
            run.updated_at = utc_now()
            return True

    async def get_run(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> RunState | None:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None:
                return None
            if tenant_id is not None:
                session = self._sessions.get(run.session_id)
                if session is None or session.tenant_id != tenant_id:
                    return None
            return copy.deepcopy(run)

    async def get_idempotency_record(
        self, tenant_id: str, scope: str, idempotency_key: str
    ) -> IdempotencyRecord | None:
        async with self._lock:
            record = self._idempotency.get((tenant_id, scope, idempotency_key))
            return copy.deepcopy(record) if record else None

    async def create_idempotency_record(self, record: IdempotencyRecord) -> bool:
        key = (record.tenant_id, record.scope, record.idempotency_key)
        async with self._lock:
            if key in self._idempotency:
                return False
            self._idempotency[key] = copy.deepcopy(record)
            return True

    async def delete_idempotency_record(
        self, tenant_id: str, scope: str, idempotency_key: str, *,
        expected_run_id: str | None = None,
    ) -> None:
        async with self._lock:
            key = (tenant_id, scope, idempotency_key)
            record = self._idempotency.get(key)
            if record and (expected_run_id is None or record.run_id == expected_run_id):
                del self._idempotency[key]

    async def get_tenant_quota(self, tenant_id: str) -> TenantQuota | None:
        async with self._lock:
            quota = self._tenant_quotas.get(tenant_id)
            return copy.deepcopy(quota) if quota else None

    async def set_tenant_quota(self, quota: TenantQuota) -> TenantQuota:
        async with self._lock:
            stored = copy.deepcopy(quota)
            stored.updated_at = utc_now()
            self._tenant_quotas[stored.tenant_id] = stored
            return copy.deepcopy(stored)

    async def list_tenant_quotas(self) -> list[TenantQuota]:
        async with self._lock:
            items = [copy.deepcopy(item) for item in self._tenant_quotas.values()]
        return sorted(items, key=lambda item: item.tenant_id)

    async def list_tenant_agent_grants(self, tenant_id: str) -> list[TenantAgentGrant]:
        async with self._lock:
            items = [
                copy.deepcopy(grant)
                for (grant_tenant, _), grant in self._tenant_agents.items()
                if grant_tenant == tenant_id
            ]
        return sorted(items, key=lambda item: item.agent_id)

    async def upsert_tenant_agent_grant(
        self, grant: TenantAgentGrant
    ) -> TenantAgentGrant:
        async with self._lock:
            key = (grant.tenant_id, grant.agent_id)
            existing = self._tenant_agents.get(key)
            stored = copy.deepcopy(grant)
            if existing is not None:
                stored.created_at = existing.created_at
            stored.updated_at = utc_now()
            self._tenant_agents[key] = stored
            return copy.deepcopy(stored)

    async def delete_tenant_agent_grants(
        self, tenant_id: str, agent_id: str | None = None
    ) -> int:
        async with self._lock:
            victims = [
                key
                for key in self._tenant_agents
                if key[0] == tenant_id and (agent_id is None or key[1] == agent_id)
            ]
            for key in victims:
                self._tenant_agents.pop(key, None)
            return len(victims)

    async def list_agent_specs(
        self, include_disabled: bool = False
    ) -> list[StoredAgentSpec]:
        async with self._lock:
            records = [
                copy.deepcopy(record)
                for record in self._agent_specs.values()
                if include_disabled or record.status == "active"
            ]
        return sorted(
            records,
            key=lambda item: (item.created_at, item.spec.agent_id, item.spec.version),
        )

    async def create_agent_spec(self, record: StoredAgentSpec) -> StoredAgentSpec:
        async with self._lock:
            key = (record.spec.agent_id, record.spec.version)
            if key in self._agent_specs:
                raise ConflictError(
                    f"AgentSpec '{record.spec.agent_id}@{record.spec.version}' already exists"
                )
            stored = copy.deepcopy(record)
            self._agent_specs[key] = stored
            return copy.deepcopy(stored)

    async def set_agent_spec_status(
        self, agent_id: str, version: str, status: str
    ) -> StoredAgentSpec | None:
        async with self._lock:
            key = (agent_id, version)
            record = self._agent_specs.get(key)
            if record is None:
                return None
            updated = StoredAgentSpec(
                spec=record.spec,
                status=status,
                created_at=record.created_at,
                updated_at=utc_now(),
                created_by=record.created_by,
            )
            self._agent_specs[key] = updated
            return copy.deepcopy(updated)

    async def increment_rate_limit(
        self, tenant_id: str, window_start: datetime
    ) -> int:
        async with self._lock:
            key = (tenant_id, window_start)
            count = self._rate_windows.get(key, 0) + 1
            self._rate_windows[key] = count
            return count

    async def count_active_runs(self, tenant_id: str) -> int:
        async with self._lock:
            active = {
                RunStatus.PENDING,
                RunStatus.RUNNING,
                RunStatus.WAITING_APPROVAL,
            }
            count = 0
            for run in self._runs.values():
                if run.status not in active:
                    continue
                session = self._sessions.get(run.session_id)
                if session is not None and session.tenant_id == tenant_id:
                    count += 1
            return count

    async def get_tenant_usage(
        self, tenant_id: str, usage_date: date
    ) -> TenantUsage:
        async with self._lock:
            usage = self._tenant_usage.get((tenant_id, usage_date))
            if usage is None:
                return TenantUsage(tenant_id=tenant_id, usage_date=usage_date)
            return copy.deepcopy(usage)

    async def add_tenant_usage(
        self,
        tenant_id: str,
        usage_date: date,
        *,
        runs_delta: int = 1,
        tokens_delta: int = 0,
    ) -> TenantUsage:
        async with self._lock:
            key = (tenant_id, usage_date)
            usage = self._tenant_usage.get(key)
            if usage is None:
                usage = TenantUsage(tenant_id=tenant_id, usage_date=usage_date)
            usage.runs_count += runs_delta
            usage.tokens_used += tokens_delta
            usage.updated_at = utc_now()
            self._tenant_usage[key] = usage
            return copy.deepcopy(usage)

    async def claim_pending_run(
        self, worker_id: str, lease_seconds: int
    ) -> RunState | None:
        async with self._lock:
            now = utc_now()
            candidates = [
                run
                for run in self._runs.values()
                if run.status == RunStatus.PENDING
                or (
                    run.status == RunStatus.RUNNING
                    and run.lease_expires_at is not None
                    and run.lease_expires_at < now
                )
                or (
                    run.status == RunStatus.WAITING_APPROVAL
                    and run.resume_in_worker
                    and (run.lease_expires_at is None or run.lease_expires_at < now)
                )
            ]
            if not candidates:
                return None
            run = min(candidates, key=lambda item: item.started_at)
            if run.status == RunStatus.PENDING:
                run.status = RunStatus.RUNNING
            run.lease_owner = worker_id
            run.lease_expires_at = now + timedelta(seconds=lease_seconds)
            run.lease_token = new_id("lease")
            run.attempts += 1
            run.version += 1
            run.updated_at = now
            return copy.deepcopy(run)

    async def renew_run_lease(
        self, run_id: str, worker_id: str, lease_token: str, lease_seconds: int
    ) -> bool:
        async with self._lock:
            run = self._runs.get(run_id)
            if (
                run is None
                or run.status not in {RunStatus.RUNNING, RunStatus.WAITING_APPROVAL}
                or run.lease_owner != worker_id
                or run.lease_token != lease_token
            ):
                return False
            now = utc_now()
            run.lease_expires_at = now + timedelta(seconds=lease_seconds)
            run.updated_at = now
            return True

    async def release_run_lease(self, run_id: str, worker_id: str, lease_token: str) -> None:
        async with self._lock:
            run = self._runs.get(run_id)
            if (
                run is not None
                and run.lease_owner == worker_id
                and run.lease_token == lease_token
            ):
                run.lease_owner = None
                run.lease_expires_at = None
                run.lease_token = None
                run.updated_at = utc_now()

    async def fail_stale_runs(self, cutoff: datetime, limit: int = 1000) -> int:
        async with self._lock:
            victims = [
                run
                for run in self._runs.values()
                if run.updated_at < cutoff
                and (
                    (
                        run.status == RunStatus.RUNNING
                        and run.lease_owner is None
                        and run.lease_expires_at is None
                    )
                    or (
                        run.status == RunStatus.PENDING
                        and not any(
                            message.role == Role.USER
                            for message in self._messages.get(run.session_id, [])
                            if message.run_id == run.run_id
                        )
                    )
                )
            ]
            for run in sorted(victims, key=lambda item: item.updated_at)[: max(1, limit)]:
                run.status = RunStatus.FAILED
                run.error_code = "RUN_ORPHANED"
                run.error_message = "Run had no worker lease and stopped updating"
                run.completed_at = utc_now()
                run.updated_at = run.completed_at
                run.version += 1
            return min(len(victims), max(1, limit))

    async def request_run_cancel(self, run_id: str) -> bool:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None:
                raise NotFoundError(f"Run '{run_id}' not found")
            if run.status in {
                RunStatus.COMPLETED,
                RunStatus.FAILED,
                RunStatus.CANCELLED,
            }:
                return False
            run.cancel_requested = True
            run.updated_at = utc_now()
            return True

    async def cancel_pending_approvals(self, run_id: str) -> None:
        async with self._lock:
            for item in self._approvals.values():
                if item.run_id == run_id and item.status == ApprovalStatus.PENDING:
                    item.status = ApprovalStatus.CANCELLED
                    item.decided_at = utc_now()

    async def append_run_event(self, event: StreamEvent) -> RunEvent:
        async with self._lock:
            if event.run_id not in self._runs:
                raise NotFoundError(f"Run '{event.run_id}' not found")
            return self._append_run_event(event)

    def _append_run_event(self, event: StreamEvent) -> RunEvent:
        events = self._run_events.setdefault(event.run_id, [])
        if event.event in TERMINAL_RUN_EVENTS:
            existing = next(
                (stored for stored in reversed(events) if stored.event in TERMINAL_RUN_EVENTS),
                None,
            )
            if existing is not None:
                return copy.deepcopy(existing)
        stored = RunEvent(
            run_id=event.run_id,
            seq=len(events) + 1,
            event=event.event,
            step=event.step,
            data=copy.deepcopy(event.persistent_data()),
            created_at=event.timestamp,
        )
        events.append(stored)
        return copy.deepcopy(stored)

    async def list_run_events(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        limit: int = 1000,
        tenant_id: str | None = None,
    ) -> list[RunEvent]:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None:
                return []
            if tenant_id is not None:
                session = self._sessions.get(run.session_id)
                if session is None or session.tenant_id != tenant_id:
                    return []
            events = self._run_events.get(run_id, [])
            selected = [item for item in events if item.seq > max(0, after_seq)]
            return [copy.deepcopy(item) for item in selected[: max(1, min(limit, 5000))]]

    async def save_checkpoint(self, checkpoint: Checkpoint) -> None:
        async with self._lock:
            ckpts = self._checkpoints.setdefault(checkpoint.run_id, [])
            ckpts = [c for c in ckpts if c.step != checkpoint.step]
            ckpts.append(copy.deepcopy(checkpoint))
            ckpts.sort(key=lambda c: c.step)
            self._checkpoints[checkpoint.run_id] = ckpts

    async def list_checkpoints(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> list[Checkpoint]:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None:
                return []
            if tenant_id is not None:
                session = self._sessions.get(run.session_id)
                if session is None or session.tenant_id != tenant_id:
                    return []
            return [copy.deepcopy(c) for c in self._checkpoints.get(run_id, [])]

    async def get_latest_checkpoint(self, run_id: str) -> Checkpoint | None:
        async with self._lock:
            ckpts = self._checkpoints.get(run_id, [])
            return copy.deepcopy(ckpts[-1]) if ckpts else None

    async def create_approval(self, approval: ApprovalRequest) -> ApprovalRequest:
        async with self._lock:
            stored = copy.deepcopy(approval)
            self._approvals[stored.approval_id] = stored
            return copy.deepcopy(stored)

    async def get_approval(
        self, approval_id: str, *, tenant_id: str | None = None
    ) -> ApprovalRequest | None:
        async with self._lock:
            item = self._approvals.get(approval_id)
            if item is None:
                return None
            if tenant_id is not None:
                session = self._sessions.get(item.session_id)
                if session is None or session.tenant_id != tenant_id:
                    return None
            return copy.deepcopy(item)

    async def list_approvals(
        self,
        *,
        run_id: str | None = None,
        tenant_id: str | None = None,
        limit: int = 1000,
    ) -> list[ApprovalRequest]:
        async with self._lock:
            items = list(self._approvals.values())
            if run_id is not None:
                items = [a for a in items if a.run_id == run_id]
            if tenant_id is not None:
                items = [
                    a
                    for a in items
                    if (session := self._sessions.get(a.session_id)) is not None
                    and session.tenant_id == tenant_id
                ]
            items.sort(key=lambda a: a.created_at)
            return [copy.deepcopy(a) for a in items[: max(1, min(limit, 5000))]]

    async def expire_pending_approvals(
        self,
        now: datetime,
        escalation_seconds: int = 0,
        *,
        tenant_id: str | None = None,
    ) -> int:
        async with self._lock:
            expired = 0
            expired_run_ids: set[str] = set()
            for item in self._approvals.values():
                if item.status != ApprovalStatus.PENDING:
                    continue
                if tenant_id is not None:
                    session = self._sessions.get(item.session_id)
                    if session is None or session.tenant_id != tenant_id:
                        continue
                if item.expires_at is not None and item.expires_at <= now:
                    item.status = ApprovalStatus.EXPIRED
                    item.decided_at = now
                    expired += 1
                    expired_run_ids.add(item.run_id)
                    continue
                if (
                    escalation_seconds > 0
                    and item.escalated_at is None
                    and item.created_at + timedelta(seconds=escalation_seconds) <= now
                ):
                    item.escalated_at = now
            for run in self._runs.values():
                if (
                    run.run_id in expired_run_ids
                    and run.status == RunStatus.WAITING_APPROVAL
                ):
                    self._append_expired_tool_messages_locked(run, now)
                    run.status = RunStatus.FAILED
                    run.error_code = "APPROVAL_EXPIRED"
                    run.error_message = "Approval expired before a reviewer decision"
                    run.completed_at = now
                    run.updated_at = now
                    run.version += 1
            return expired

    def _append_expired_tool_messages_locked(
        self, run: RunState, now: datetime
    ) -> None:
        messages = self._messages.setdefault(run.session_id, [])
        completed = {
            message.tool_call_id
            for message in messages
            if message.role == Role.TOOL
            and message.run_id == run.run_id
            and message.metadata.get("step") == run.current_step
        }
        calls = list(run.pending_tool_calls)
        if not calls:
            calls = [
                ToolCall(
                    id=approval.tool_call_id,
                    name=approval.tool_name,
                    arguments=approval.arguments,
                )
                for approval in self._approvals.values()
                if approval.run_id == run.run_id
            ]
        inserted = False
        for call in calls:
            if call.id in completed:
                continue
            messages.append(
                Message(
                    role=Role.TOOL,
                    name=call.name,
                    tool_call_id=call.id,
                    content=(
                        f"[审批过期] 工具调用 '{call.name}' 未执行；"
                        "如需继续请重新发起。"
                    ),
                    metadata={
                        "approval_expired": True,
                        "step": run.current_step,
                    },
                    run_id=run.run_id,
                    seq_no=len(messages) + 1,
                    created_at=now,
                )
            )
            completed.add(call.id)
            inserted = True
        if inserted:
            self._sessions[run.session_id].updated_at = now
        run.pending_tool_calls = []

    async def decide_approval(
        self, approval_id: str, decision: ApprovalDecision, *, resume_async: bool = False
    ) -> ApprovalRequest:
        async with self._lock:
            item = self._approvals.get(approval_id)
            if item is None:
                raise NotFoundError(f"Approval '{approval_id}' not found")
            now = utc_now()
            if item.status == ApprovalStatus.PENDING and item.expires_at and item.expires_at <= now:
                item.status = ApprovalStatus.EXPIRED
                item.decided_at = now
                run = self._runs.get(item.run_id)
                if run is not None and run.status == RunStatus.WAITING_APPROVAL:
                    self._append_expired_tool_messages_locked(run, now)
                    run.status = RunStatus.FAILED
                    run.error_code = "APPROVAL_EXPIRED"
                    run.error_message = "Approval expired before a reviewer decision"
                    run.completed_at = now
                    run.updated_at = now
                    run.version += 1
                raise ApprovalExpiredError(f"Approval '{approval_id}' has expired")
            if item.status != ApprovalStatus.PENDING:
                raise ConcurrencyConflictError(
                    f"Approval '{approval_id}' already decided with status '{item.status.value}'"
                )
            if resume_async:
                run = self._runs.get(item.run_id)
                if (
                    run is None or run.status != RunStatus.WAITING_APPROVAL
                    or run.pending_approval_id != approval_id or run.execution_token
                    or run.cancel_requested
                ):
                    raise ConcurrencyConflictError("Run cannot be queued for approval resume")
                run.resume_in_worker = True
                run.version += 1
                run.updated_at = now
            item.status = ApprovalStatus.APPROVED if decision.approved else ApprovalStatus.REJECTED
            item.reviewer = decision.reviewer
            item.review_comment = decision.comment
            item.decided_at = utc_now()
            return copy.deepcopy(item)

    async def save_trace_span(self, span: TraceSpan) -> None:
        async with self._lock:
            self._spans.setdefault(span.run_id, []).append(copy.deepcopy(span))

    async def list_trace_spans(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> list[TraceSpan]:
        async with self._lock:
            run = self._runs.get(run_id)
            if run is None:
                return []
            if tenant_id is not None:
                session = self._sessions.get(run.session_id)
                if session is None or session.tenant_id != tenant_id:
                    return []
            return [copy.deepcopy(s) for s in self._spans.get(run_id, [])]
