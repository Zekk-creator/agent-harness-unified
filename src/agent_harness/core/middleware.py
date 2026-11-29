"""Composable middleware pipeline and built-in enterprise guardrails."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any

from agent_harness.core.errors import GuardrailViolationError
from agent_harness.core.pii import (
    PII_PLACEHOLDER_INSTRUCTION,
    PIIVault,
    PIISanitizer,
)
from agent_harness.core.types import Message, Role, RunState, ToolCall, ToolResult

logger = logging.getLogger("agent_harness.middleware")


@dataclass
class MiddlewareContext:
    run_state: RunState
    step: int
    metadata: dict[str, Any] = field(default_factory=dict)
    pii_vault: PIIVault = field(default_factory=PIIVault)


class Middleware:
    """Base lifecycle middleware hook interface."""

    name: str = "middleware"

    def validate_input(self, text: str) -> None:
        """Validate a *new* user input before it is persisted or queued.

        This hook is intentionally synchronous and step-free: the runtime calls it
        at the ingress of stream_run/enqueue_run, before any DB write, so a blocked
        input never becomes part of the session history.
        """

    async def before_model(
        self, ctx: MiddlewareContext, messages: list[Message]
    ) -> list[Message]:
        return messages

    async def after_model(self, ctx: MiddlewareContext, message: Message) -> Message:
        return message

    async def before_tool(self, ctx: MiddlewareContext, tool_call: ToolCall) -> ToolCall:
        return tool_call

    async def after_tool(
        self, ctx: MiddlewareContext, tool_call: ToolCall, result: ToolResult
    ) -> ToolResult:
        return result


class PIIRedactionMiddleware(Middleware):
    """双向 PII 网关：模型侧脱敏，工具/出口侧按 vault 还原。

    - 内容与 tool_call 参数在进入模型前替换为会话级占位符（[PHONE_1] 等）；
    - 工具执行前由 ToolExecutor 按同一个 vault 还原参数；
    - 工具输出与 assistant 输出再脱敏后落库；
    - API key / Bearer token 属于不可还原密钥，静态打码。
    """

    name = "pii_redaction"

    SECRET_PATTERNS: list[tuple[str, re.Pattern[str], str]] = [
        ("api_key", re.compile(r"\b(sk-[A-Za-z0-9_-]{16,})\b"), "[REDACTED_API_KEY]"),
        (
            "bearer_token",
            re.compile(r"(?i)(Bearer\s+[A-Za-z0-9._\-]{20,})"),
            "Bearer [REDACTED_TOKEN]",
        ),
    ]

    def __init__(self, sanitizer: PIISanitizer | None = None) -> None:
        self._sanitizer = sanitizer or PIISanitizer()

    def redact_secrets(self, text: str) -> str:
        redacted = text
        for _, pattern, replacement in self.SECRET_PATTERNS:
            redacted = pattern.sub(replacement, redacted)
        return redacted

    def redact_secrets_payload(self, payload: Any) -> Any:
        if isinstance(payload, str):
            return self.redact_secrets(payload)
        if isinstance(payload, dict):
            return {key: self.redact_secrets_payload(value) for key, value in payload.items()}
        if isinstance(payload, list):
            return [self.redact_secrets_payload(item) for item in payload]
        return payload

    def sanitize_text(self, text: str, vault: PIIVault) -> str:
        return self.redact_secrets(self._sanitizer.sanitize_text(text, vault))

    def sanitize_message(self, ctx: MiddlewareContext, message: Message) -> Message:
        vault = ctx.pii_vault
        content = self.sanitize_text(message.content, vault)
        tool_calls = [
            ToolCall(
                id=call.id,
                name=call.name,
                arguments=self.redact_secrets_payload(
                    self._sanitizer.sanitize_payload(call.arguments, vault)
                ),
            )
            for call in message.tool_calls
        ]
        if content == message.content and tool_calls == message.tool_calls:
            return message
        return Message(
            message_id=message.message_id,
            role=message.role,
            content=content,
            name=message.name,
            tool_call_id=message.tool_call_id,
            tool_calls=tool_calls,
            pinned=message.pinned,
            metadata={**message.metadata, "pii_redacted": True},
            created_at=message.created_at,
            seq_no=message.seq_no,
            run_id=message.run_id,
        )

    async def before_model(
        self, ctx: MiddlewareContext, messages: list[Message]
    ) -> list[Message]:
        sanitized = [self.sanitize_message(ctx, message) for message in messages]
        if ctx.pii_vault.forward_map and not any(
            message.role == Role.SYSTEM
            and PII_PLACEHOLDER_INSTRUCTION in message.content
            for message in sanitized
        ):
            insert_at = 1 if sanitized and sanitized[0].role == Role.SYSTEM else 0
            sanitized.insert(
                insert_at,
                Message(role=Role.SYSTEM, content=PII_PLACEHOLDER_INSTRUCTION),
            )
        return sanitized

    async def after_model(self, ctx: MiddlewareContext, message: Message) -> Message:
        return self.sanitize_message(ctx, message)

    async def after_tool(
        self, ctx: MiddlewareContext, tool_call: ToolCall, result: ToolResult
    ) -> ToolResult:
        result.output = self.sanitize_text(result.output, ctx.pii_vault)
        if result.error:
            result.error = self.sanitize_text(result.error, ctx.pii_vault)
        return result


class PolicyGuardrailMiddleware(Middleware):
    """Blocks disallowed prompt patterns or forbidden tool invocations."""

    name = "policy_guardrail"

    DEFAULT_BLOCKED_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
        ("rm_rf_root", re.compile(r"(?i)\brm\s+-rf\s+/(\s|$)")),
        ("drop_database", re.compile(r"(?i)\bDROP\s+DATABASE\b")),
    ]

    def __init__(
        self,
        *,
        blocked_tools: set[str] | None = None,
        blocked_patterns: list[tuple[str, re.Pattern[str]]] | None = None,
    ) -> None:
        self.blocked_tools = blocked_tools or set()
        self.blocked_patterns = (
            list(blocked_patterns) if blocked_patterns is not None else list(self.DEFAULT_BLOCKED_PATTERNS)
        )

    def _check_text(self, text: str, *, step: int | None = None) -> None:
        for rule_name, pattern in self.blocked_patterns:
            if pattern.search(text):
                raise GuardrailViolationError(
                    f"Input blocked by policy rule '{rule_name}'",
                    details={"rule": rule_name, "step": step},
                )

    def validate_input(self, text: str) -> None:
        self._check_text(text)

    async def before_model(
        self, ctx: MiddlewareContext, messages: list[Message]
    ) -> list[Message]:
        # Only the *current run's* user input is re-checked here. Historical user
        # messages are deliberately ignored: if they matched a rule they would
        # otherwise brick every later run in the session. New input is validated
        # before persistence by AgentRuntime.validate_input(), so this is only a
        # defense-in-depth check for callers that bypass that ingress.
        for msg in messages:
            if msg.role.value != "user":
                continue
            if msg.run_id is not None and msg.run_id != ctx.run_state.run_id:
                continue
            self._check_text(msg.content, step=ctx.step)
        return messages

    async def before_tool(self, ctx: MiddlewareContext, tool_call: ToolCall) -> ToolCall:
        if tool_call.name in self.blocked_tools:
            raise GuardrailViolationError(
                f"Tool '{tool_call.name}' is blocked by policy",
                details={"tool_name": tool_call.name, "step": ctx.step},
            )
        serialized_args = str(tool_call.arguments)
        for rule_name, pattern in self.blocked_patterns:
            if pattern.search(serialized_args):
                raise GuardrailViolationError(
                    f"Tool '{tool_call.name}' arguments blocked by policy rule '{rule_name}'",
                    details={"tool_name": tool_call.name, "rule": rule_name, "step": ctx.step},
                )
        return tool_call


class AuditLogMiddleware(Middleware):
    """Emits structured audit logs for every model turn and tool execution."""

    name = "audit_log"

    async def after_model(self, ctx: MiddlewareContext, message: Message) -> Message:
        logger.info(
            "model_turn run_id=%s step=%s tool_calls=%d content_len=%d",
            ctx.run_state.run_id,
            ctx.step,
            len(message.tool_calls),
            len(message.content),
        )
        return message

    async def after_tool(
        self, ctx: MiddlewareContext, tool_call: ToolCall, result: ToolResult
    ) -> ToolResult:
        logger.info(
            "tool_exec run_id=%s step=%s tool=%s ok=%s attempts=%d duration_ms=%.2f",
            ctx.run_state.run_id,
            ctx.step,
            tool_call.name,
            result.ok,
            result.attempts,
            result.duration_ms,
        )
        return result


class MiddlewarePipeline:
    """Executes registered middlewares in deterministic order."""

    def __init__(self, middlewares: list[Middleware] | None = None) -> None:
        self._middlewares = list(middlewares or [])

    def add(self, middleware: Middleware) -> None:
        self._middlewares.append(middleware)

    def contains(self, middleware_type: type[Middleware]) -> bool:
        return any(isinstance(item, middleware_type) for item in self._middlewares)

    def validate_input(self, text: str) -> None:
        for middleware in self._middlewares:
            middleware.validate_input(text)

    async def run_before_model(
        self, ctx: MiddlewareContext, messages: list[Message]
    ) -> list[Message]:
        current = messages
        for mw in self._middlewares:
            current = await mw.before_model(ctx, current)
        return current

    async def run_after_model(self, ctx: MiddlewareContext, message: Message) -> Message:
        current = message
        for mw in self._middlewares:
            current = await mw.after_model(ctx, current)
        return current

    async def run_before_tool(self, ctx: MiddlewareContext, tool_call: ToolCall) -> ToolCall:
        current = tool_call
        for mw in self._middlewares:
            current = await mw.before_tool(ctx, current)
        return current

    async def run_after_tool(
        self, ctx: MiddlewareContext, tool_call: ToolCall, result: ToolResult
    ) -> ToolResult:
        current = result
        for mw in self._middlewares:
            current = await mw.after_tool(ctx, tool_call, current)
        return current
