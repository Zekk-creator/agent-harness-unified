"""Tool specification, execution context, and @tool decorator."""

from __future__ import annotations

import inspect
from dataclasses import dataclass, field
from typing import Any, Callable, get_type_hints

from pydantic import BaseModel

from agent_harness.core.pii import PIIVault
from agent_harness.core.types import RiskLevel


@dataclass(frozen=True)
class ToolContext:
    """注入给工具执行的只读运行时上下文：身份、作用域与角色。"""

    session_id: str = ""
    run_id: str = ""
    tenant_id: str = "default"
    user_id: str = "anonymous"
    roles: tuple[str, ...] = ()
    pii_vault: PIIVault | None = None
    idempotency_key: str = ""

    def has_any_role(self, required: tuple[str, ...]) -> bool:
        return not required or any(role in self.roles for role in required)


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
    handler: Callable[..., Any] | None = None
    parameters_schema: dict[str, Any] = field(default_factory=dict)
    args_schema: type[BaseModel] | None = None
    risk_level: RiskLevel = RiskLevel.LOW
    requires_approval: bool = False
    required_roles: tuple[str, ...] = ()
    idempotent: bool = False
    system: bool = False
    timeout_seconds: float = 30.0
    max_retries: int = 1
    retry_backoff_seconds: float = 0.25
    sandbox_image: str | None = None

    def to_openai_tool(self) -> dict[str, Any]:
        if self.args_schema is not None:
            parameters = self.args_schema.model_json_schema()
            parameters.pop("title", None)
        else:
            parameters = self.parameters_schema
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": parameters,
            },
        }

    def to_metadata_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "risk_level": self.risk_level.value,
            "requires_approval": self.requires_approval,
            "isolated": self.sandbox_image is not None,
            "required_roles": list(self.required_roles),
            "idempotent": self.idempotent,
            "system": self.system,
            "timeout_seconds": self.timeout_seconds,
            "max_retries": self.max_retries,
            "args_schema": self.args_schema.__name__ if self.args_schema else None,
            "parameters": self.parameters_schema,
        }


def tool(
    *,
    name: str | None = None,
    description: str | None = None,
    risk_level: RiskLevel = RiskLevel.LOW,
    requires_approval: bool = False,
    required_roles: tuple[str, ...] = (),
    idempotent: bool = False,
    system: bool = False,
    timeout_seconds: float = 30.0,
    max_retries: int = 1,
    parameters_schema: dict[str, Any] | None = None,
    args_schema: type[BaseModel] | None = None,
) -> Callable[[Callable[..., Any]], ToolSpec]:
    """Decorator turning a sync or async Python function into a ToolSpec.

    普通函数：参数按类型注解自动生成 JSON Schema，调用时以 ``handler(**arguments)`` 执行。
    Pydantic 工具：传 ``args_schema=YourModel``，handler 签名应为 ``(args, ctx)``，
    执行前会做严格校验，并把只读 ToolContext 注入进去。
    """

    def decorator(fn: Callable[..., Any]) -> ToolSpec:
        tool_name = name or fn.__name__
        tool_desc = (description or inspect.getdoc(fn) or f"Execute {tool_name}").strip()
        if parameters_schema is not None:
            schema = parameters_schema
        elif args_schema is not None:
            schema = args_schema.model_json_schema()
        else:
            schema = build_parameters_schema(fn)
        return ToolSpec(
            name=tool_name,
            description=tool_desc,
            handler=fn,
            parameters_schema=schema,
            args_schema=args_schema,
            risk_level=risk_level,
            requires_approval=requires_approval,
            required_roles=required_roles,
            idempotent=idempotent,
            system=system,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
        )

    return decorator
