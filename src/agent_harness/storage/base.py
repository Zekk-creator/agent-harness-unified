"""Abstract StorageBackend contract for sessions, runs, checkpoints, approvals, and traces."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date, datetime
from typing import Any

from agent_harness.core.spec import StoredAgentSpec
from agent_harness.core.types import (
    ApiKey,
    IdempotencyRecord,
    TenantAgentGrant,
    TenantQuota,
    TenantUsage,
    ApprovalDecision,
    ApprovalRequest,
    Checkpoint,
    Message,
    RunEvent,
    RunState,
    Session,
    StreamEvent,
    ToolInvocation,
    TraceSpan,
)


class StorageBackend(ABC):
    """Persistence contract implemented by PostgresStorage and InMemoryStorage."""

    async def initialize(self) -> None:
        """Open connection pools and verify readiness."""

    async def close(self) -> None:
        """Close connection pools and release resources."""

    async def healthcheck(self) -> bool:
        """Return True if the backing store is reachable."""
        return True

    # --- Sessions ---
    @abstractmethod
    async def create_session(self, session: Session) -> Session: ...

    @abstractmethod
    async def get_session_tenant(self, session_id: str) -> str | None: ...

    @abstractmethod
    async def get_session(
        self, session_id: str, *, tenant_id: str | None = None
    ) -> Session | None: ...

    @abstractmethod
    async def list_sessions(
        self, *, tenant_id: str | None = None, user_id: str | None = None, limit: int = 50
    ) -> list[Session]: ...

    @abstractmethod
    async def save_session_vault(self, session_id: str, vault: dict[str, Any]) -> None: ...

    @abstractmethod
    async def save_session_metadata(self, session_id: str, metadata: dict[str, Any]) -> None: ...

    # --- Messages ---
    @abstractmethod
    async def append_message(
        self, session_id: str, message: Message, *, run_id: str | None = None
    ) -> None: ...

    @abstractmethod
    async def list_messages(self, session_id: str) -> list[Message]: ...

    @abstractmethod
    async def get_run_input_message(self, session_id: str, run_id: str) -> Message | None: ...

    @abstractmethod
    async def list_run_context_messages(self, session_id: str, run_id: str) -> list[Message]: ...

    # --- Runs & Checkpoints ---
    @abstractmethod
    async def create_run(
        self, run: RunState, *, single_active: bool = False
    ) -> RunState:
        """Create a run without an input message.

        This is a low-level primitive (maintenance and tests); the HTTP
        admission path creates runs through ``create_run_with_input`` so the
        tenant concurrency check and the input write share one transaction.
        """
        ...

    @abstractmethod
    async def create_run_with_input(
        self,
        run: RunState,
        message: Message,
        vault: dict[str, Any] | None,
        *,
        single_active: bool = False,
        tenant_concurrency_limit: int = 0,
    ) -> RunState:
        """Create run + first user message (+ vault) atomically.

        When ``tenant_concurrency_limit`` is positive the tenant's active-run
        count is checked inside the same transaction and the write is rejected
        with ``TENANT_CONCURRENCY_EXCEEDED`` at the limit. Implementations must
        serialize that check per tenant (for example with a tenant-scoped
        transaction lock): a check performed outside the write transaction lets
        two concurrent submissions on different sessions both observe a free
        slot. Zero or negative disables the check.
        """
        ...

    @abstractmethod
    async def update_run(self, run: RunState, *, expected_version: int | None = None) -> RunState: ...

    @abstractmethod
    async def touch_run(self, run_id: str) -> bool: ...

    @abstractmethod
    async def renew_execution_lock(self, run_id: str, token: str) -> bool: ...

    @abstractmethod
    async def get_run(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> RunState | None: ...

    @abstractmethod
    async def append_run_event(self, event: StreamEvent) -> RunEvent: ...

    @abstractmethod
    async def list_run_events(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        limit: int = 1000,
        tenant_id: str | None = None,
    ) -> list[RunEvent]: ...

    @abstractmethod
    async def save_checkpoint(self, checkpoint: Checkpoint) -> None: ...

    @abstractmethod
    async def list_checkpoints(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> list[Checkpoint]: ...

    @abstractmethod
    async def get_latest_checkpoint(self, run_id: str) -> Checkpoint | None: ...

    # --- Approvals (HITL) ---
    @abstractmethod
    async def create_approval(self, approval: ApprovalRequest) -> ApprovalRequest: ...

    @abstractmethod
    async def get_approval(
        self, approval_id: str, *, tenant_id: str | None = None
    ) -> ApprovalRequest | None: ...

    @abstractmethod
    async def list_approvals(
        self, *, run_id: str | None = None, tenant_id: str | None = None
    ) -> list[ApprovalRequest]: ...

    @abstractmethod
    async def expire_pending_approvals(
        self,
        now: datetime,
        escalation_seconds: int = 0,
        *,
        tenant_id: str | None = None,
    ) -> int: ...

    @abstractmethod
    async def decide_approval(
        self, approval_id: str, decision: ApprovalDecision, *, resume_async: bool = False
    ) -> ApprovalRequest: ...

    # --- Traces ---
    @abstractmethod
    async def save_trace_span(self, span: TraceSpan) -> None: ...

    @abstractmethod
    async def list_trace_spans(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> list[TraceSpan]: ...

    # --- Vault key rotation ---
    @abstractmethod
    async def list_sessions_with_vault(
        self, limit: int, after_session_id: str | None = None
    ) -> list[Session]: ...

    @abstractmethod
    async def update_session_vault_if(
        self, session_id: str, expected: dict[str, Any], new_vault: dict[str, Any]
    ) -> bool: ...

    # --- Data lifecycle ---
    @abstractmethod
    async def delete_session(
        self, session_id: str, *, tenant_id: str | None = None
    ) -> bool: ...

    @abstractmethod
    async def list_messages_page(
        self,
        session_id: str,
        limit: int,
        before_seq: int | None = None,
        *,
        tenant_id: str | None = None,
    ) -> tuple[list[Message], bool]: ...

    @abstractmethod
    async def count_sessions_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int: ...

    @abstractmethod
    async def purge_sessions_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int: ...

    @abstractmethod
    async def purge_idempotency_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int: ...

    @abstractmethod
    async def purge_rate_limit_windows_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int: ...

    # --- Background worker leases / queue ---
    @abstractmethod
    async def claim_pending_run(
        self, worker_id: str, lease_seconds: int
    ) -> RunState | None: ...

    @abstractmethod
    async def renew_run_lease(
        self, run_id: str, worker_id: str, lease_token: str, lease_seconds: int
    ) -> bool: ...

    @abstractmethod
    async def release_run_lease(self, run_id: str, worker_id: str, lease_token: str) -> None: ...

    @abstractmethod
    async def fail_stale_runs(self, cutoff: datetime, limit: int = 1000) -> int: ...

    # --- API idempotency ---
    @abstractmethod
    async def get_idempotency_record(
        self, tenant_id: str, scope: str, idempotency_key: str
    ) -> IdempotencyRecord | None: ...

    @abstractmethod
    async def create_idempotency_record(self, record: IdempotencyRecord) -> bool: ...

    @abstractmethod
    async def delete_idempotency_record(
        self, tenant_id: str, scope: str, idempotency_key: str, *,
        expected_run_id: str | None = None,
    ) -> None: ...

    # --- Tenant quotas / usage / rate limiting ---
    @abstractmethod
    async def get_tenant_quota(self, tenant_id: str) -> TenantQuota | None: ...

    @abstractmethod
    async def set_tenant_quota(self, quota: TenantQuota) -> TenantQuota: ...

    @abstractmethod
    async def list_tenant_quotas(self) -> list[TenantQuota]: ...

    # --- Tenant Agent allowlist ---
    @abstractmethod
    async def list_tenant_agent_grants(self, tenant_id: str) -> list[TenantAgentGrant]: ...

    @abstractmethod
    async def upsert_tenant_agent_grant(
        self, grant: TenantAgentGrant
    ) -> TenantAgentGrant: ...

    @abstractmethod
    async def delete_tenant_agent_grants(
        self, tenant_id: str, agent_id: str | None = None
    ) -> int: ...

    # --- DB-backed AgentSpec catalog (global; admin/CLI managed) ---
    @abstractmethod
    async def list_agent_specs(
        self, include_disabled: bool = False
    ) -> list[StoredAgentSpec]: ...

    @abstractmethod
    async def create_agent_spec(self, record: StoredAgentSpec) -> StoredAgentSpec: ...

    @abstractmethod
    async def set_agent_spec_status(
        self, agent_id: str, version: str, status: str
    ) -> StoredAgentSpec | None: ...

    @abstractmethod
    async def increment_rate_limit(
        self, tenant_id: str, window_start: datetime
    ) -> int: ...

    @abstractmethod
    async def count_active_runs(self, tenant_id: str) -> int: ...

    @abstractmethod
    async def get_tenant_usage(
        self, tenant_id: str, usage_date: date
    ) -> TenantUsage: ...

    @abstractmethod
    async def add_tenant_usage(
        self,
        tenant_id: str,
        usage_date: date,
        *,
        runs_delta: int = 1,
        tokens_delta: int = 0,
    ) -> TenantUsage: ...

    # --- Run cancellation ---
    @abstractmethod
    async def request_run_cancel(self, run_id: str) -> bool: ...

    @abstractmethod
    async def cancel_pending_approvals(self, run_id: str) -> None: ...

    # --- Per-tenant API keys ---
    @abstractmethod
    async def create_api_key(self, api_key: ApiKey) -> ApiKey: ...

    @abstractmethod
    async def get_api_key_by_hash(self, key_hash: str) -> ApiKey | None: ...

    @abstractmethod
    async def list_api_keys(self, tenant_id: str | None = None) -> list[ApiKey]: ...

    @abstractmethod
    async def revoke_api_key(self, key_id: str) -> None: ...

    @abstractmethod
    async def touch_api_key(self, key_id: str) -> None: ...

    # --- High-risk tool invocations ---
    @abstractmethod
    async def begin_tool_invocation(
        self, invocation: ToolInvocation
    ) -> ToolInvocation | None: ...

    @abstractmethod
    async def finish_tool_invocation(
        self, run_id: str, tool_call_id: str, status: str, output: str | None
    ) -> None: ...

    @abstractmethod
    async def get_tool_invocation(
        self, run_id: str, tool_call_id: str
    ) -> ToolInvocation | None: ...

    # --- Artifacts ---
    @abstractmethod
    async def save_artifact(self, session_id: str, run_id: str, content: str) -> str: ...

    @abstractmethod
    async def read_artifact(
        self, artifact_id: str, session_id: str, offset: int, limit: int
    ) -> tuple[str, int] | None: ...
