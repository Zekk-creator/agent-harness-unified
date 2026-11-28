"""Tool specification and @tool decorator with automatic OpenAI JSON Schema generation."""

from __future__ import annotations

import inspect
from dataclasses import dataclass, field
from typing import Any, Callable, get_type_hints

from agent_harness.core.types import RiskLevel


def _py_type_to_json_schema(annotation: Any) -> dict[str, Any]:
    origin = getattr(annotation, "__origin__", None)
    if annotation is str:
        return {"type": "string"}
    if annotation is int:
        return {"type": "integer"}
    if annotation is float:
        return {"type": "number"}
    if annotation is bool:
        return {"type": "boolean"}
    if annotation is list or origin is list:
        args = getattr(annotation, "__args__", ())
        item_schema = _py_type_to_json_schema(args[0]) if args else {"type": "string"}
        return {"type": "array", "items": item_schema}
    if annotation is dict or origin is dict:
        return {"type": "object"}
    return {"type": "string"}


def build_parameters_schema(fn: Callable[..., Any]) -> dict[str, Any]:
    sig = inspect.signature(fn)
    try:
        hints = get_type_hints(fn)
    except Exception:
        hints = {}

    properties: dict[str, Any] = {}
    required: list[str] = []

    for param_name, param in sig.parameters.items():
        if param_name in {"self", "cls"}:
            continue
        ann = hints.get(param_name, str)
        prop_schema = _py_type_to_json_schema(ann)
        if param.default is not inspect.Parameter.empty:
            prop_schema["default"] = param.default
        else:
            required.append(param_name)
        properties[param_name] = prop_schema

    return {
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": False,
    }


@dataclass
class ToolSpec:
    name: str
    description: str
    handler: Callable[..., Any]
    parameters_schema: dict[str, Any] = field(default_factory=dict)
    risk_level: RiskLevel = RiskLevel.LOW
    requires_approval: bool = False
    idempotent: bool = False
    timeout_seconds: float = 30.0
    max_retries: int = 1
    retry_backoff_seconds: float = 0.25

    def to_openai_tool(self) -> dict[str, Any]:
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters_schema,
            },
        }

    def to_metadata_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "risk_level": self.risk_level.value,
            "requires_approval": self.requires_approval,
            "idempotent": self.idempotent,
            "timeout_seconds": self.timeout_seconds,
            "max_retries": self.max_retries,
            "parameters": self.parameters_schema,
        }


def tool(
    *,
    name: str | None = None,
    description: str | None = None,
    risk_level: RiskLevel = RiskLevel.LOW,
    requires_approval: bool = False,
    idempotent: bool = False,
    timeout_seconds: float = 30.0,
    max_retries: int = 1,
    parameters_schema: dict[str, Any] | None = None,
) -> Callable[[Callable[..., Any]], ToolSpec]:
    """Decorator turning a sync or async Python function into a ToolSpec."""

    def decorator(fn: Callable[..., Any]) -> ToolSpec:
        tool_name = name or fn.__name__
        tool_desc = (description or inspect.getdoc(fn) or f"Execute {tool_name}").strip()
        schema = parameters_schema or build_parameters_schema(fn)
        return ToolSpec(
            name=tool_name,
            description=tool_desc,
            handler=fn,
            parameters_schema=schema,
            risk_level=risk_level,
            requires_approval=requires_approval,
            idempotent=idempotent,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
        )

    return decorator
