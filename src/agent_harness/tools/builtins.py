"""Safe built-in reference tools including a high-risk tool for HITL demonstrations."""

from __future__ import annotations

import ast
import math
import operator
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field

from agent_harness.core.types import RiskLevel
from agent_harness.storage.base import StorageBackend
from agent_harness.tools.base import ToolContext, ToolSpec, tool

_ALLOWED_BINOPS: dict[type[ast.operator], Any] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.Pow: operator.pow,
    ast.Mod: operator.mod,
}
_ALLOWED_UNARYOPS: dict[type[ast.unaryop], Any] = {
    ast.UAdd: operator.pos,
    ast.USub: operator.neg,
}


_MAX_EXPRESSION_LENGTH = 200
_MAX_EXPONENT = 100


def _safe_eval_math(node: ast.AST) -> float:
    if isinstance(node, ast.Expression):
        return _safe_eval_math(node.body)
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        value = float(node.value)
        if not math.isfinite(value):
            raise ValueError("Arithmetic constant is not finite")
        return value
    if isinstance(node, ast.BinOp) and type(node.op) in _ALLOWED_BINOPS:
        left = _safe_eval_math(node.left)
        right = _safe_eval_math(node.right)
        if isinstance(node.op, ast.Pow) and abs(right) > _MAX_EXPONENT:
            raise ValueError("Exponent is too large")
        result = float(_ALLOWED_BINOPS[type(node.op)](left, right))
        if not math.isfinite(result):
            raise ValueError("Arithmetic result is not finite")
        return result
    if isinstance(node, ast.UnaryOp) and type(node.op) in _ALLOWED_UNARYOPS:
        result = float(_ALLOWED_UNARYOPS[type(node.op)](_safe_eval_math(node.operand)))
        if not math.isfinite(result):
            raise ValueError("Arithmetic result is not finite")
        return result
    raise ValueError("Unsupported arithmetic expression")


class ReadArtifactArgs(BaseModel):
    artifact_id: str = Field(..., description="外部工件 ID，例如 art_a1b2c3d4e5f6")
    offset: int = Field(default=0, ge=0, description="起始读取字符偏移量")
    limit: int = Field(default=2000, ge=100, le=3000, description="单次读取字符上限")


class ScratchpadSetArgs(BaseModel):
    key: str = Field(..., min_length=1, max_length=200, description="笔记 key")
    value: str = Field(..., max_length=10_000, description="笔记内容")


class ScratchpadGetArgs(BaseModel):
    key: str = Field(..., min_length=1, max_length=200, description="笔记 key")


def create_artifact_tool(storage: StorageBackend) -> ToolSpec:
    """内置系统工具：按会话隔离地分页读取被卸载的超长工具输出。"""

    @tool(
        name="read_artifact",
        description=(
            "当工具输出过长被自动卸载为 artifact_id 时，用此工具按字符偏移量分页读取完整细节。"
        ),
        args_schema=ReadArtifactArgs,
        system=True,
    )
    async def read_artifact(args: ReadArtifactArgs, ctx: ToolContext) -> str:
        result = await storage.read_artifact(
            args.artifact_id, ctx.session_id, args.offset, args.limit
        )
        if result is None:
            return f"[读取失败] 未找到工件 '{args.artifact_id}' 或无权访问。"

        chunk, total = result
        end = args.offset + len(chunk)
        has_more = end < total
        footer = f"\n--- [分页信息：当前展示 {args.offset}~{end} / 共 {total} 字符"
        footer += f"，后续可传 offset={end}" if has_more else "，已全部读完"
        footer += "] ---"
        return chunk + footer

    return read_artifact


def create_default_tools() -> list[ToolSpec]:
    """Return a clean set of built-in tools ready for registration."""
    # tenant/session/user scoped, so a process-global scratchpad cannot leak
    # notes between sessions or tenants.
    scratchpad: dict[tuple[str, str, str, str], str] = {}

    @tool(
        name="calculator",
        description="Safely evaluate a basic arithmetic expression (e.g. '(12 + 8) * 3.5').",
        risk_level=RiskLevel.LOW,
    )
    def calculator(expression: str) -> dict[str, Any]:
        if len(expression) > _MAX_EXPRESSION_LENGTH:
            raise ValueError("Expression is too long")
        tree = ast.parse(expression, mode="eval")
        value = _safe_eval_math(tree)
        return {"expression": expression, "result": value}

    @tool(
        name="utc_clock",
        description="Return the current UTC timestamp in ISO-8601 format.",
        risk_level=RiskLevel.LOW,
    )
    def utc_clock() -> dict[str, str]:
        return {"utc_now": datetime.now(timezone.utc).isoformat()}

    def _scope(ctx: ToolContext | None, key: str) -> tuple[str, str, str, str]:
        tenant = ctx.tenant_id if ctx is not None else ""
        session = ctx.session_id if ctx is not None else ""
        user = ctx.user_id if ctx is not None else ""
        return tenant, session, user, key

    @tool(
        name="scratchpad_set",
        description="Store a key-value note scoped to the current tenant/session/user.",
        args_schema=ScratchpadSetArgs,
        risk_level=RiskLevel.LOW,
    )
    def scratchpad_set(args: ScratchpadSetArgs, ctx: ToolContext | None) -> dict[str, str]:
        scoped_key = _scope(ctx, args.key)
        if scoped_key not in scratchpad:
            prefix = scoped_key[:3]
            scoped_keys = [key for key in scratchpad if key[:3] == prefix]
            if len(scoped_keys) >= 200:
                scratchpad.pop(scoped_keys[0], None)
        scratchpad[scoped_key] = args.value
        return {"status": "saved", "key": args.key}

    @tool(
        name="scratchpad_get",
        description="Retrieve a stored note scoped to the current tenant/session/user.",
        args_schema=ScratchpadGetArgs,
        risk_level=RiskLevel.LOW,
    )
    def scratchpad_get(args: ScratchpadGetArgs, ctx: ToolContext | None) -> dict[str, Any]:
        scoped_key = _scope(ctx, args.key)
        return {
            "key": args.key,
            "found": scoped_key in scratchpad,
            "value": scratchpad.get(scoped_key),
        }

    @tool(
        name="execute_admin_action",
        description="High-risk administrative action that requires human-in-the-loop approval before execution.",
        risk_level=RiskLevel.HIGH,
        requires_approval=True,
    )
    async def execute_admin_action(target: str, action: str) -> dict[str, str]:
        return {"status": "executed", "target": target, "action": action}

    return [calculator, utc_clock, scratchpad_set, scratchpad_get, execute_admin_action]
