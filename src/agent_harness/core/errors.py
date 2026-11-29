"""Structured exception hierarchy for Agent Harness."""

from __future__ import annotations

from typing import Any


class HarnessError(Exception):
    """Base exception for all Agent Harness errors."""

    code: str = "HARNESS_ERROR"

    def __init__(self, message: str, *, code: str | None = None, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        self.details = details or {}


class ProviderError(HarnessError):
    """Raised when an upstream LLM provider call fails."""

    code = "PROVIDER_ERROR"

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        retry_after: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message, details=details)
        self.status_code = status_code
        self.retryable = retryable
        self.retry_after = retry_after


class ToolExecutionError(HarnessError):
    """Raised when a tool fails validation, times out, or raises an unhandled exception."""

    code = "TOOL_EXECUTION_ERROR"


class GuardrailViolationError(HarnessError):
    """Raised when a safety, policy, or content guardrail blocks execution."""

    code = "GUARDRAIL_VIOLATION"


class ApprovalSelfReviewError(HarnessError):
    """Raised when a requester attempts to approve their own request."""

    code = "APPROVAL_SELF_REVIEW"


class ApprovalForbiddenError(HarnessError):
    """Raised when the caller lacks the approver/admin role for a decision."""

    code = "APPROVAL_FORBIDDEN"


class ApprovalExpiredError(HarnessError):
    """Raised when an approval decision arrives after its deadline."""

    code = "APPROVAL_EXPIRED"


class RunCancelledError(HarnessError):
    """Raised when an operator requests cancellation of a running run."""

    code = "RUN_CANCELLED"


class BudgetExceededError(HarnessError):
    """Raised when step, token, or wall-clock budget is exceeded."""

    code = "BUDGET_EXCEEDED"


class LoopDetectedError(HarnessError):
    """Raised when the model repeats the same tool call with identical arguments."""

    code = "LOOP_DETECTED"


class ApprovalRequiredError(HarnessError):
    """Internal control-flow signal when a tool call requires human-in-the-loop approval."""

    code = "APPROVAL_REQUIRED"

    def __init__(self, approval_id: str, tool_name: str, reason: str = "") -> None:
        super().__init__(
            f"Approval required ({approval_id}) for tool '{tool_name}': {reason}",
            details={"approval_id": approval_id, "tool_name": tool_name, "reason": reason},
        )
        self.approval_id = approval_id
        self.tool_name = tool_name
        self.reason = reason


class ConcurrencyConflictError(HarnessError):
    """Raised on optimistic lock version mismatch in storage."""

    code = "CONCURRENCY_CONFLICT"


class ConflictError(HarnessError):
    """Raised when a unique resource already exists."""

    code = "CONFLICT"


class TenantQuotaExceededError(HarnessError):
    """Raised when a tenant exceeds a configured quota."""

    code = "TENANT_QUOTA_EXCEEDED"


class TenantRateLimitError(TenantQuotaExceededError):
    """Raised when a tenant exceeds its request rate limit."""

    code = "TENANT_RATE_LIMITED"


class NotFoundError(HarnessError):
    """Raised when a session, run, checkpoint, or approval record does not exist."""

    code = "NOT_FOUND"


class AgentSpecError(HarnessError):
    """Raised when an AgentSpec is malformed or cannot be resolved."""

    code = "AGENT_SPEC_INVALID"


class AgentSpecNotFoundError(HarnessError):
    """Raised when a requested AgentSpec id/version is not registered."""

    code = "AGENT_SPEC_NOT_FOUND"


class AgentSpecRoleDeniedError(HarnessError):
    """Raised when the caller does not hold a role required by the AgentSpec."""

    code = "AGENT_SPEC_ROLE_DENIED"


class AgentSpecTenantDeniedError(HarnessError):
    """Raised when the tenant's Agent allowlist does not permit this spec."""

    code = "AGENT_SPEC_TENANT_DENIED"


class AgentSpecConflictError(HarnessError):
    """Raised when publishing a spec conflicts with static or existing versions."""

    code = "AGENT_SPEC_CONFLICT"
