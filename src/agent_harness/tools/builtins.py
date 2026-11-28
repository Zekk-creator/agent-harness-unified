"""Safe built-in reference tools including a high-risk tool for HITL demonstrations."""

from __future__ import annotations

import ast
import operator
from datetime import datetime, timezone
from typing import Any

from agent_harness.core.types import RiskLevel
from agent_harness.tools.base import ToolSpec, tool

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


def _safe_eval_math(node: ast.AST) -> float:
    if isinstance(node, ast.Expression):
        return _safe_eval_math(node.body)
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        return float(node.value)
    if isinstance(node, ast.BinOp) and type(node.op) in _ALLOWED_BINOPS:
        return float(_ALLOWED_BINOPS[type(node.op)](_safe_eval_math(node.left), _safe_eval_math(node.right)))
    if isinstance(node, ast.UnaryOp) and type(node.op) in _ALLOWED_UNARYOPS:
        return float(_ALLOWED_UNARYOPS[type(node.op)](_safe_eval_math(node.operand)))
    raise ValueError("Unsupported arithmetic expression")


def create_default_tools() -> list[ToolSpec]:
    """Return a clean set of built-in tools ready for registration."""
    scratchpad: dict[str, str] = {}

    @tool(
        name="calculator",
        description="Safely evaluate a basic arithmetic expression (e.g. '(12 + 8) * 3.5').",
        risk_level=RiskLevel.LOW,
    )
    def calculator(expression: str) -> dict[str, Any]:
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

    @tool(
        name="scratchpad_set",
        description="Store a key-value note in the runtime scratchpad.",
        risk_level=RiskLevel.LOW,
    )
    def scratchpad_set(key: str, value: str) -> dict[str, str]:
        scratchpad[key] = value
        return {"status": "saved", "key": key}

    @tool(
        name="scratchpad_get",
        description="Retrieve a stored note from the runtime scratchpad by key.",
        risk_level=RiskLevel.LOW,
    )
    def scratchpad_get(key: str) -> dict[str, Any]:
        return {"key": key, "found": key in scratchpad, "value": scratchpad.get(key)}

    @tool(
        name="execute_admin_action",
        description="High-risk administrative action that requires human-in-the-loop approval before execution.",
        risk_level=RiskLevel.HIGH,
        requires_approval=True,
    )
    async def execute_admin_action(target: str, action: str) -> dict[str, str]:
        return {"status": "executed", "target": target, "action": action}

    return [calculator, utc_clock, scratchpad_set, scratchpad_get, execute_admin_action]
