"""Canonical domain models for Agent Harness.

Uses stdlib dataclasses so core runtime stays lightweight, fast, and independent
of Pydantic v1/v2 version differences.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from enum import Enum
from typing import Any


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


class Role(str, Enum):
    SYSTEM = "system"
    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"


class RunStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    WAITING_APPROVAL = "waiting_approval"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL_RUN_STATUSES = frozenset({RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED})
TERMINAL_RUN_EVENTS = frozenset(f"run.{status.value}" for status in TERMINAL_RUN_STATUSES)


class RiskLevel(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class ApprovalStatus(str, Enum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


@dataclass
class Usage:
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0

    def add(self, other: "Usage") -> None:
        self.prompt_tokens += other.prompt_tokens
        self.completion_tokens += other.completion_tokens
        self.total_tokens += other.total_tokens

    def to_dict(self) -> dict[str, int]:
        return {
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "Usage":
        if not data:
            return cls()
        return cls(
            prompt_tokens=int(data.get("prompt_tokens", 0)),
            completion_tokens=int(data.get("completion_tokens", 0)),
            total_tokens=int(data.get("total_tokens", 0)),
        )


@dataclass
class ToolCall:
    id: str
    name: str
    arguments: dict[str, Any] = field(default_factory=dict)

    def to_openai_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "type": "function",
            "function": {
                "name": self.name,
                "arguments": json.dumps(self.arguments, ensure_ascii=False),
            },
        }

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "name": self.name, "arguments": self.arguments}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ToolCall":
        args = data.get("arguments", {})
        if isinstance(args, str):
            try:
                args = json.loads(args) if args.strip() else {}
            except json.JSONDecodeError:
                args = {"_raw": args}
        return cls(id=str(data["id"]), name=str(data["name"]), arguments=args)


@dataclass
class ToolResult:
    tool_call_id: str
    tool_name: str
    output: str
    ok: bool = True
    error: str | None = None
    duration_ms: float = 0.0
    attempts: int = 1
    truncated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "tool_call_id": self.tool_call_id,
            "tool_name": self.tool_name,
            "output": self.output,
            "ok": self.ok,
            "error": self.error,
            "duration_ms": self.duration_ms,
            "attempts": self.attempts,
            "truncated": self.truncated,
        }


@dataclass
class Message:
    role: Role
    content: str = ""
    message_id: str = field(default_factory=lambda: new_id("msg"))
    name: str | None = None
    tool_call_id: str | None = None
    tool_calls: list[ToolCall] = field(default_factory=list)
    pinned: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=utc_now)
    seq_no: int | None = None
    run_id: str | None = None

    def to_openai_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "role": self.role.value,
            "content": self.content,
        }
        if self.name:
            payload["name"] = self.name
        if self.tool_call_id:
            payload["tool_call_id"] = self.tool_call_id
        if self.tool_calls:
            payload["tool_calls"] = [tc.to_openai_dict() for tc in self.tool_calls]
        return payload

    def to_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "role": self.role.value,
            "content": self.content,
            "name": self.name,
            "tool_call_id": self.tool_call_id,
            "tool_calls": [tc.to_dict() for tc in self.tool_calls],
            "pinned": self.pinned,
            "metadata": self.metadata,
            "created_at": self.created_at.isoformat(),
            "seq_no": self.seq_no,
            "run_id": self.run_id,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Message":
        created = data.get("created_at")
        created_dt = (
            datetime.fromisoformat(created)
            if isinstance(created, str)
            else (created if isinstance(created, datetime) else utc_now())
        )
        return cls(
            message_id=str(data.get("message_id") or new_id("msg")),
            role=Role(data["role"]),
            content=str(data.get("content") or ""),
            name=data.get("name"),
            tool_call_id=data.get("tool_call_id"),
            tool_calls=[ToolCall.from_dict(tc) for tc in data.get("tool_calls", [])],
            pinned=bool(data.get("pinned", False)),
            metadata=dict(data.get("metadata") or {}),
            created_at=created_dt,
            seq_no=data.get("seq_no"),
            run_id=data.get("run_id"),
        )


@dataclass
class Session:
    session_id: str = field(default_factory=lambda: new_id("sess"))
    tenant_id: str = "default"
    user_id: str = "anonymous"
    title: str = ""
    system_prompt: str = "You are a reliable enterprise AI assistant."
    allowed_tools: list[str] | None = None
    user_roles: tuple[str, ...] = ("user",)
    metadata: dict[str, Any] = field(default_factory=dict)
    # AgentSpec 绑定：保存 spec 快照，保证会话不随 registry 变化而漂移。
    agent_id: str | None = None
    agent_version: str | None = None
    agent_spec: dict[str, Any] = field(default_factory=dict)
    agent_spec_hash: str | None = None
    # 会话级 PII 映射表；不放进 to_dict，避免通过 API 泄露。
    pii_vault: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "tenant_id": self.tenant_id,
            "user_id": self.user_id,
            "title": self.title,
            "system_prompt": self.system_prompt,
            "allowed_tools": self.allowed_tools,
            "user_roles": list(self.user_roles),
            "metadata": self.metadata,
            "agent_id": self.agent_id,
            "agent_version": self.agent_version,
            "agent_spec_hash": self.agent_spec_hash,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class ApiKey:
    """按租户签发的 API Key；数据库只存 hash，明文只在创建时返回一次。"""

    tenant_id: str
    name: str
    key_hash: str
    roles: tuple[str, ...] = ("user",)
    active: bool = True
    key_id: str = field(default_factory=lambda: new_id("key"))
    created_at: datetime = field(default_factory=utc_now)
    last_used_at: datetime | None = None
    expires_at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "key_id": self.key_id,
            "tenant_id": self.tenant_id,
            "name": self.name,
            "roles": list(self.roles),
            "active": self.active,
            "created_at": self.created_at.isoformat(),
            "last_used_at": self.last_used_at.isoformat() if self.last_used_at else None,
            "expires_at": self.expires_at.isoformat() if self.expires_at else None,
        }


@dataclass
class IdempotencyRecord:
    """API 幂等键到 run_id 的映射。"""

    idempotency_key: str
    tenant_id: str
    scope: str
    request_hash: str
    run_id: str
    created_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "tenant_id": self.tenant_id,
            "scope": self.scope,
            "request_hash": self.request_hash,
            "run_id": self.run_id,
            "created_at": self.created_at.isoformat(),
        }


@dataclass
class TenantQuota:
    """租户配额；0 表示不限制。"""

    tenant_id: str
    max_concurrent_runs: int = 0
    max_requests_per_minute: int = 0
    max_tokens_per_day: int = 0
    updated_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "max_concurrent_runs": self.max_concurrent_runs,
            "max_requests_per_minute": self.max_requests_per_minute,
            "max_tokens_per_day": self.max_tokens_per_day,
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class TenantAgentGrant:
    """租户级 Agent 白名单条目；versions 为空表示允许该 Agent 的所有版本。"""

    tenant_id: str
    agent_id: str
    versions: tuple[str, ...] = ()
    enabled: bool = True
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "agent_id": self.agent_id,
            "versions": list(self.versions),
            "enabled": self.enabled,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class TenantUsage:
    tenant_id: str
    usage_date: date
    runs_count: int = 0
    tokens_used: int = 0
    updated_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "usage_date": self.usage_date.isoformat(),
            "runs_count": self.runs_count,
            "tokens_used": self.tokens_used,
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class ToolInvocation:
    """高危工具执行流水：用于崩溃恢复时的防重复执行与幂等键传递。"""

    run_id: str
    session_id: str
    tool_call_id: str
    tool_name: str
    idempotency_key: str
    status: str = "started"  # started | succeeded | failed
    output: str | None = None
    invocation_id: str = field(default_factory=lambda: new_id("inv"))
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "invocation_id": self.invocation_id,
            "run_id": self.run_id,
            "session_id": self.session_id,
            "tool_call_id": self.tool_call_id,
            "tool_name": self.tool_name,
            "idempotency_key": self.idempotency_key,
            "status": self.status,
            "output": self.output,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class ApprovalRequest:
    run_id: str
    session_id: str
    step: int
    tool_call_id: str
    tool_name: str
    arguments: dict[str, Any]
    risk_level: RiskLevel
    reason: str = ""
    requester_id: str = ""
    requester_subject: str = ""
    expires_at: datetime | None = None
    escalated_at: datetime | None = None
    approval_id: str = field(default_factory=lambda: new_id("appr"))
    status: ApprovalStatus = ApprovalStatus.PENDING
    reviewer: str | None = None
    review_comment: str | None = None
    created_at: datetime = field(default_factory=utc_now)
    decided_at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "approval_id": self.approval_id,
            "run_id": self.run_id,
            "session_id": self.session_id,
            "step": self.step,
            "tool_call_id": self.tool_call_id,
            "tool_name": self.tool_name,
            "arguments": self.arguments,
            "risk_level": self.risk_level.value,
            "reason": self.reason,
            "requester_id": self.requester_id,
            "requester_subject": self.requester_subject,
            "status": self.status.value,
            "reviewer": self.reviewer,
            "review_comment": self.review_comment,
            "created_at": self.created_at.isoformat(),
            "expires_at": self.expires_at.isoformat() if self.expires_at else None,
            "escalated_at": self.escalated_at.isoformat() if self.escalated_at else None,
            "decided_at": self.decided_at.isoformat() if self.decided_at else None,
        }


@dataclass
class ApprovalDecision:
    approved: bool
    reviewer: str = "operator"
    comment: str = ""


@dataclass
class RunState:
    run_id: str = field(default_factory=lambda: new_id("run"))
    session_id: str = ""
    status: RunStatus = RunStatus.PENDING
    model: str = ""
    temperature: float | None = None
    current_step: int = 0
    version: int = 1
    input_text: str = ""
    final_output: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    usage: Usage = field(default_factory=Usage)
    pending_tool_calls: list[ToolCall] = field(default_factory=list)
    pending_approval_id: str | None = None
    cancel_requested: bool = False
    cancelled_at: datetime | None = None
    lease_owner: str | None = None
    lease_expires_at: datetime | None = None
    lease_token: str | None = None
    # Resume 执行锁：防止并发 /resume 重复执行同一批工具。不放进 to_dict，
    # 通过 run metadata 的内部字段持久化。
    execution_token: str | None = None
    execution_started_at: datetime | None = None
    execution_deadline_at: float | None = None
    execution_time_remaining: float | None = None
    resume_in_worker: bool = False
    attempts: int = 0
    # 来自 AgentSpec 的预算覆盖；None 表示继承平台设置，运行时会取更小值。
    budget: dict[str, float] | None = None
    # 创建 run 时冻结的调用方角色（与 session 角色取交集），worker/resume 使用
    # 该快照执行工具 RBAC，避免会话创建后角色被撤销仍继续生效。
    tool_roles: tuple[str, ...] | None = None
    # 认证主体标识（服务端写入），用于审批四眼原则，不放入 to_dict。
    requester_subject: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    started_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)
    completed_at: datetime | None = None

    def terminal_event(self) -> StreamEvent:
        """Build the persistent terminal event. The authorized API renders output."""
        if self.status not in TERMINAL_RUN_STATUSES:
            raise ValueError("Run is still active")
        if self.status == RunStatus.COMPLETED:
            data = {"usage": self.usage.to_dict()}
        elif self.status == RunStatus.CANCELLED:
            data = {"reason": self.error_message, "usage": self.usage.to_dict()}
        else:
            data = {"error_code": self.error_code, "error_message": self.error_message}
        return StreamEvent(
            event=f"run.{self.status.value}",
            run_id=self.run_id,
            step=self.current_step,
            data=data,
            timestamp=self.completed_at or self.updated_at,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "session_id": self.session_id,
            "status": self.status.value,
            "model": self.model,
            "temperature": self.temperature,
            "current_step": self.current_step,
            "version": self.version,
            "input_text": self.input_text,
            "final_output": self.final_output,
            "error_code": self.error_code,
            "error_message": self.error_message,
            "usage": self.usage.to_dict(),
            "pending_tool_calls": [tc.to_dict() for tc in self.pending_tool_calls],
            "pending_approval_id": self.pending_approval_id,
            "cancel_requested": self.cancel_requested,
            "cancelled_at": self.cancelled_at.isoformat() if self.cancelled_at else None,
            "lease_owner": self.lease_owner,
            "lease_expires_at": self.lease_expires_at.isoformat() if self.lease_expires_at else None,
            "attempts": self.attempts,
            "metadata": self.metadata,
            "started_at": self.started_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
        }


@dataclass
class Checkpoint:
    run_id: str
    session_id: str
    step: int
    status: RunStatus
    state: dict[str, Any]
    checkpoint_id: str = field(default_factory=lambda: new_id("ckpt"))
    created_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "checkpoint_id": self.checkpoint_id,
            "run_id": self.run_id,
            "session_id": self.session_id,
            "step": self.step,
            "status": self.status.value,
            "state": self.state,
            "created_at": self.created_at.isoformat(),
        }


@dataclass
class TraceSpan:
    trace_id: str
    run_id: str
    name: str
    kind: str
    span_id: str = field(default_factory=lambda: new_id("span"))
    parent_span_id: str | None = None
    status: str = "ok"
    attributes: dict[str, Any] = field(default_factory=dict)
    started_at: datetime = field(default_factory=utc_now)
    ended_at: datetime | None = None
    duration_ms: float | None = None

    def finish(self, *, status: str = "ok", attributes: dict[str, Any] | None = None) -> None:
        self.ended_at = utc_now()
        self.status = status
        if attributes:
            self.attributes.update(attributes)
        self.duration_ms = round((self.ended_at - self.started_at).total_seconds() * 1000.0, 3)

    def to_dict(self) -> dict[str, Any]:
        return {
            "span_id": self.span_id,
            "trace_id": self.trace_id,
            "parent_span_id": self.parent_span_id,
            "run_id": self.run_id,
            "name": self.name,
            "kind": self.kind,
            "status": self.status,
            "attributes": self.attributes,
            "started_at": self.started_at.isoformat(),
            "ended_at": self.ended_at.isoformat() if self.ended_at else None,
            "duration_ms": self.duration_ms,
        }


@dataclass
class RunEvent:
    """Persisted lifecycle event for async run replay/SSE."""

    run_id: str
    seq: int
    event: str
    step: int
    data: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "seq": self.seq,
            "event": self.event,
            "step": self.step,
            "data": self.data,
            "created_at": self.created_at.isoformat(),
        }

    def to_sse(self) -> str:
        return f"event: {self.event}\ndata: {json.dumps(self.to_dict(), ensure_ascii=False)}\n\n"


@dataclass
class StreamEvent:
    event: str
    run_id: str
    step: int
    data: dict[str, Any] = field(default_factory=dict)
    timestamp: datetime = field(default_factory=utc_now)

    def persistent_data(self) -> dict[str, Any]:
        if self.event == "run.completed":
            return {key: value for key, value in self.data.items() if key != "output"}
        return self.data

    def to_sse(self) -> str:
        payload = {
            "event": self.event,
            "run_id": self.run_id,
            "step": self.step,
            "timestamp": self.timestamp.isoformat(),
            "data": self.data,
        }
        return f"event: {self.event}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
