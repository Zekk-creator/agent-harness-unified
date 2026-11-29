"""ToolRegistry and resilient ToolExecutor with validation, timeout, and retry."""

from __future__ import annotations

import asyncio
import inspect
import json
import time
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ValidationError
from referencing import Registry
from referencing.exceptions import Unresolvable

from agent_harness.core.context import ContextManager
from agent_harness.core.pii import PIISanitizer
from agent_harness.core.types import RiskLevel, ToolCall, ToolResult
from agent_harness.tools.base import ToolContext, ToolSpec
from agent_harness.tools.sandbox import DockerToolRunner, IMAGE_REFERENCE


class ToolRegistry:
    """Central registry for tools exposed to an AgentRuntime."""

    _RESERVED_SYSTEM_NAMES = {"read_artifact"}

    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}
        self._system_tools: set[str] = set()

    def register(self, spec: ToolSpec) -> None:
        if spec.name in self._RESERVED_SYSTEM_NAMES:
            raise ValueError(
                f"tool name '{spec.name}' is reserved for a system tool"
            )
        if spec.name in self._tools:
            raise ValueError(f"tool '{spec.name}' is already registered")
        if spec.sandbox_image is None:
            if not callable(spec.handler):
                raise ValueError(f"tool '{spec.name}' needs a callable handler")
        elif spec.handler is not None or not IMAGE_REFERENCE.fullmatch(spec.sandbox_image):
            raise ValueError(f"tool '{spec.name}' needs a valid Docker image and no in-process handler")
        elif spec.args_schema is None:
            try:
                Draft202012Validator.check_schema(spec.parameters_schema)
            except SchemaError as exc:
                raise ValueError(f"tool '{spec.name}' needs a valid JSON Schema") from exc
        self._tools[spec.name] = spec

    def register_system(self, spec: ToolSpec) -> None:
        """注册底座内置系统工具：不受会话 allowed_tools 白名单限制。"""
        if spec.sandbox_image is not None or not callable(spec.handler):
            raise ValueError("system tools require an in-process handler")
        self._tools[spec.name] = spec
        self._system_tools.add(spec.name)

    def register_many(self, specs: list[ToolSpec]) -> None:
        for spec in specs:
            self.register(spec)

    def get(self, name: str) -> ToolSpec | None:
        return self._tools.get(name)

    def list_specs(self) -> list[ToolSpec]:
        return list(self._tools.values())

    def is_allowed(self, tool_name: str, allowed_tools: list[str] | None) -> bool:
        """None 表示不限制（兼容旧会话）；系统工具始终允许。"""
        if tool_name in self._system_tools:
            return True
        return allowed_tools is None or tool_name in allowed_tools

    def is_authorized(self, tool_name: str, roles: tuple[str, ...]) -> bool:
        spec = self._tools.get(tool_name)
        if spec is None or not spec.required_roles:
            return True
        return any(role in roles for role in spec.required_roles)

    def to_openai_tools(
        self, allowed_tools: list[str] | None = None, *, roles: tuple[str, ...] | None = None
    ) -> list[dict[str, Any]]:
        return [
            spec.to_openai_tool()
            for name, spec in self._tools.items()
            if self.is_allowed(name, allowed_tools)
            and (roles is None or self.is_authorized(name, roles))
        ]

    def needs_approval(self, tool_name: str, *, require_for_high_risk: bool = True) -> bool:
        spec = self._tools.get(tool_name)
        if spec is None:
            return False
        if spec.requires_approval:
            return True
        if require_for_high_risk and spec.risk_level in {RiskLevel.HIGH, RiskLevel.CRITICAL}:
            return True
        return False


class ToolExecutor:
    """Executes tool calls safely with argument validation, timeouts, retries, and truncation."""

    def __init__(
        self,
        registry: ToolRegistry,
        *,
        context_manager: ContextManager | None = None,
        pii_sanitizer: PIISanitizer | None = None,
        sandbox_enabled: bool = False,
    ) -> None:
        self._registry = registry
        self._context_manager = context_manager or ContextManager()
        self._sanitizer = pii_sanitizer or PIISanitizer()
        self._sandbox = DockerToolRunner() if sandbox_enabled else None

    def _validate_arguments(self, spec: ToolSpec, arguments: dict[str, Any]) -> str | None:
        if not isinstance(arguments, dict):
            return "Tool arguments must be a JSON object."
        if spec.sandbox_image is not None:
            try:
                if not Draft202012Validator(spec.parameters_schema, registry=Registry()).is_valid(arguments):
                    return "Tool arguments did not match the sandbox tool schema."
            except (Unresolvable, RecursionError):
                return "Sandbox tool schema could not be resolved."
            return None
        required = spec.parameters_schema.get("required", [])
        missing = [key for key in required if key not in arguments]
        if missing:
            return f"Missing required arguments: {', '.join(missing)}"
        return None

    async def execute(
        self,
        tool_call: ToolCall,
        *,
        context: ToolContext | None = None,
        allowed_tools: list[str] | None = None,
    ) -> ToolResult:
        start = time.perf_counter()

        if not self._registry.is_allowed(tool_call.name, allowed_tools):
            return ToolResult(
                tool_call_id=tool_call.id,
                tool_name=tool_call.name,
                output=f"Error: Tool '{tool_call.name}' is not allowed for this agent.",
                ok=False,
                error="TOOL_NOT_ALLOWED",
                duration_ms=round((time.perf_counter() - start) * 1000.0, 3),
            )

        spec = self._registry.get(tool_call.name)
        if spec is None:
            return ToolResult(
                tool_call_id=tool_call.id,
                tool_name=tool_call.name,
                output=f"Error: Tool '{tool_call.name}' is not registered.",
                ok=False,
                error="TOOL_NOT_FOUND",
                duration_ms=round((time.perf_counter() - start) * 1000.0, 3),
            )

        roles = context.roles if context else ()
        if not self._registry.is_authorized(tool_call.name, roles):
            return ToolResult(
                tool_call_id=tool_call.id,
                tool_name=tool_call.name,
                output=(
                    f"Error: user lacks required role(s) {list(spec.required_roles)} "
                    f"for tool '{tool_call.name}'."
                ),
                ok=False,
                error="FORBIDDEN",
                duration_ms=round((time.perf_counter() - start) * 1000.0, 3),
            )

        # 模型看到的是占位符；真正交给业务工具前按同一个 vault 还原。
        # 落盘/审批仍使用 tool_call.arguments（占位符），避免明文入库。
        arguments = tool_call.arguments
        if context is not None and context.pii_vault is not None:
            arguments = self._sanitizer.restore_payload(arguments, context.pii_vault)

        validated_args: BaseModel | None = None
        if spec.args_schema is not None:
            try:
                validated_args = spec.args_schema.model_validate(arguments)
            except ValidationError as exc:
                return ToolResult(
                    tool_call_id=tool_call.id,
                    tool_name=tool_call.name,
                    output=f"Error: invalid arguments for '{tool_call.name}': {exc}",
                    ok=False,
                    error="INVALID_ARGUMENTS",
                    duration_ms=round((time.perf_counter() - start) * 1000.0, 3),
                )
        else:
            validation_err = self._validate_arguments(spec, arguments)
            if validation_err:
                return ToolResult(
                    tool_call_id=tool_call.id,
                    tool_name=tool_call.name,
                    output=f"Error: {validation_err}",
                    ok=False,
                    error="INVALID_ARGUMENTS",
                    duration_ms=round((time.perf_counter() - start) * 1000.0, 3),
                )

        # 只有显式声明幂等、且不是高危/审批类工具，才允许自动重试。
        # 高危写操作一旦超时或抛异常，重试可能造成重复执行（退款两次、重复改配置）。
        retry_allowed = (
            spec.idempotent
            and not spec.requires_approval
            and spec.risk_level in {RiskLevel.LOW, RiskLevel.MEDIUM}
        )
        last_err: str | None = None
        attempts = 0
        max_attempts = max(1, spec.max_retries + 1) if retry_allowed else 1

        for attempt in range(max_attempts):
            attempts = attempt + 1
            try:
                raw_result = await asyncio.wait_for(
                    self._invoke_handler(spec, arguments, validated_args, context),
                    timeout=spec.timeout_seconds,
                )
                output_str = (
                    raw_result
                    if isinstance(raw_result, str)
                    else json.dumps(raw_result, ensure_ascii=False, default=str)
                )
                return ToolResult(
                    tool_call_id=tool_call.id,
                    tool_name=tool_call.name,
                    output=output_str,
                    ok=True,
                    duration_ms=round((time.perf_counter() - start) * 1000.0, 3),
                    attempts=attempts,
                )
            except asyncio.TimeoutError:
                last_err = f"Tool '{tool_call.name}' timed out after {spec.timeout_seconds}s"
            except Exception as exc:
                last_err = f"{type(exc).__name__}: {exc}"

            if attempt < max_attempts - 1:
                await asyncio.sleep(spec.retry_backoff_seconds * (2**attempt))

        return ToolResult(
            tool_call_id=tool_call.id,
            tool_name=tool_call.name,
            output=f"Error executing '{tool_call.name}': {last_err}",
            ok=False,
            error=last_err,
            duration_ms=round((time.perf_counter() - start) * 1000.0, 3),
            attempts=attempts,
        )

    async def _invoke_handler(
        self,
        spec: ToolSpec,
        arguments: dict[str, Any],
        validated_args: BaseModel | None,
        context: ToolContext | None,
    ) -> Any:
        if spec.sandbox_image is not None:
            if self._sandbox is None:
                raise RuntimeError("Docker tool sandbox is disabled")
            payload = validated_args.model_dump(mode="json") if validated_args is not None else arguments
            return await self._sandbox.execute(spec.sandbox_image, payload, context)

        if spec.args_schema is not None:
            if inspect.iscoroutinefunction(spec.handler):
                return await spec.handler(validated_args, context)
            return await asyncio.to_thread(spec.handler, validated_args, context)

        if inspect.iscoroutinefunction(spec.handler):
            return await spec.handler(**arguments)
        return await asyncio.to_thread(spec.handler, **arguments)
