"""Declarative AgentSpec contract for the harness/business boundary.

An AgentSpec is an immutable, versioned blueprint of an agent: prompt, model
preference, tool allowlist, required roles and budget overrides. The harness
validates and resolves it; business packages only submit it.
"""

from __future__ import annotations

import hashlib
import copy
import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from importlib.metadata import entry_points
from typing import Any, Mapping, Sequence

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from agent_harness.core.errors import (
    AgentSpecError,
    AgentSpecNotFoundError,
    AgentSpecRoleDeniedError,
)
from agent_harness.core.types import TenantAgentGrant, utc_now
from agent_harness.tools.registry import ToolRegistry

_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_ROLE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,63}$")


def _canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _require_name(value: Any, field_name: str, pattern: re.Pattern[str] = _NAME_RE) -> str:
    if not isinstance(value, str) or not pattern.fullmatch(value):
        raise AgentSpecError(
            f"invalid AgentSpec {field_name}: {value!r}",
            details={"field": field_name, "value": value},
        )
    return value


@dataclass(frozen=True)
class AgentLimits:
    """Per-agent budget overrides. None means "inherit the platform setting".

    These are upper bounds proposed by the spec; the runtime always takes the
    minimum of the spec and the current platform limit.
    """

    max_steps: int | None = None
    max_total_tokens: int | None = None
    run_timeout_seconds: float | None = None

    def __post_init__(self) -> None:
        for name, value in (
            ("max_steps", self.max_steps),
            ("max_total_tokens", self.max_total_tokens),
            ("run_timeout_seconds", self.run_timeout_seconds),
        ):
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise AgentSpecError(
                    f"AgentLimits.{name} must be a number",
                    details={"field": name, "value": value},
                )
            if name in {"max_steps", "max_total_tokens"} and not isinstance(value, int):
                raise AgentSpecError(
                    f"AgentLimits.{name} must be an integer",
                    details={"field": name, "value": value},
                )
            if value <= 0:
                raise AgentSpecError(
                    f"AgentLimits.{name} must be positive",
                    details={"field": name, "value": value},
                )

    def to_dict(self) -> dict[str, Any]:
        return {
            name: value
            for name, value in (
                ("max_steps", self.max_steps),
                ("max_total_tokens", self.max_total_tokens),
                ("run_timeout_seconds", self.run_timeout_seconds),
            )
            if value is not None
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any] | None) -> "AgentLimits":
        if not data:
            return cls()
        if not isinstance(data, Mapping):
            raise AgentSpecError("AgentLimits must be an object")
        return cls(
            max_steps=data.get("max_steps"),
            max_total_tokens=data.get("max_total_tokens"),
            run_timeout_seconds=data.get("run_timeout_seconds"),
        )


@dataclass(frozen=True)
class AgentSpec:
    """Immutable agent blueprint owned by business code, validated by the base."""

    agent_id: str
    version: str = "1"
    system_prompt: str = ""
    tools: tuple[str, ...] = ()
    required_roles: tuple[str, ...] = ()
    model: str | None = None
    temperature: float | None = None
    limits: AgentLimits = field(default_factory=AgentLimits)
    description: str = ""
    metadata: Mapping[str, Any] = field(default_factory=dict)
    output_schema: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        if isinstance(self.tools, str):
            raise AgentSpecError("AgentSpec.tools must be a sequence of names")
        if isinstance(self.required_roles, str):
            raise AgentSpecError("AgentSpec.required_roles must be a sequence")
        object.__setattr__(self, "tools", tuple(self.tools or ()))
        object.__setattr__(self, "required_roles", tuple(self.required_roles or ()))
        object.__setattr__(self, "metadata", dict(self.metadata or {}))
        if self.limits is None:
            object.__setattr__(self, "limits", AgentLimits())
        elif isinstance(self.limits, Mapping):
            object.__setattr__(self, "limits", AgentLimits.from_dict(self.limits))
        if self.output_schema is not None:
            if not isinstance(self.output_schema, Mapping):
                raise AgentSpecError("AgentSpec.output_schema must be a JSON Schema object")
            try:
                schema = json.loads(json.dumps(dict(self.output_schema), allow_nan=False))
                Draft202012Validator.check_schema(schema)
            except (TypeError, ValueError, SchemaError) as exc:
                raise AgentSpecError("AgentSpec.output_schema is not a valid JSON Schema") from exc
            object.__setattr__(self, "output_schema", schema)
        self.validate()

    def validate(self) -> None:
        _require_name(self.agent_id, "agent_id")
        _require_name(self.version, "version")
        if not isinstance(self.system_prompt, str) or not self.system_prompt.strip():
            raise AgentSpecError(
                "AgentSpec.system_prompt must be a non-empty string",
                details={"agent_id": self.agent_id},
            )
        if not isinstance(self.description, str):
            raise AgentSpecError("AgentSpec.description must be a string")

        if len(set(self.tools)) != len(self.tools):
            raise AgentSpecError(
                "AgentSpec.tools contains duplicates",
                details={"agent_id": self.agent_id, "tools": list(self.tools)},
            )
        for tool_name in self.tools:
            _require_name(tool_name, "tool")

        if len(set(self.required_roles)) != len(self.required_roles):
            raise AgentSpecError(
                "AgentSpec.required_roles contains duplicates",
                details={"agent_id": self.agent_id},
            )
        for role in self.required_roles:
            _require_name(role, "required_role", _ROLE_RE)

        if self.model is not None and (
            not isinstance(self.model, str) or not self.model.strip()
        ):
            raise AgentSpecError("AgentSpec.model must be a non-empty string")
        if self.temperature is not None:
            if isinstance(self.temperature, bool) or not isinstance(
                self.temperature, (int, float)
            ):
                raise AgentSpecError("AgentSpec.temperature must be a number")
            if not 0 <= float(self.temperature) <= 2:
                raise AgentSpecError(
                    "AgentSpec.temperature must be between 0 and 2",
                    details={"temperature": self.temperature},
                )
        try:
            _canonical_json(dict(self.metadata))
        except (TypeError, ValueError) as exc:
            raise AgentSpecError(
                "AgentSpec.metadata must be JSON serializable",
                details={"agent_id": self.agent_id, "error": str(exc)},
            ) from exc

    @property
    def fingerprint(self) -> str:
        return hashlib.sha256(
            _canonical_json(self.to_dict()).encode("utf-8")
        ).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        return {
            "agent_id": self.agent_id,
            "version": self.version,
            "system_prompt": self.system_prompt,
            "tools": list(self.tools),
            "required_roles": list(self.required_roles),
            "model": self.model,
            "temperature": self.temperature,
            "limits": self.limits.to_dict(),
            "description": self.description,
            "metadata": dict(self.metadata),
            **({"output_schema": copy.deepcopy(self.output_schema)} if self.output_schema is not None else {}),
        }

    def public_dict(self) -> dict[str, Any]:
        """Discovery view: no prompt/metadata, safe to return to callers."""
        return {
            "agent_id": self.agent_id,
            "version": self.version,
            "description": self.description,
            "model": self.model,
            "temperature": self.temperature,
            "tools": list(self.tools),
            "required_roles": list(self.required_roles),
            "limits": self.limits.to_dict(),
            "fingerprint": self.fingerprint,
            **({"output_schema": copy.deepcopy(self.output_schema)} if self.output_schema is not None else {}),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "AgentSpec":
        if not isinstance(data, Mapping):
            raise AgentSpecError("AgentSpec payload must be an object")
        tools_raw = data.get("tools") or ()
        if isinstance(tools_raw, str) or not isinstance(
            tools_raw, (list, tuple)
        ):
            raise AgentSpecError("AgentSpec.tools must be a sequence of names")
        roles_raw = data.get("required_roles") or ()
        if isinstance(roles_raw, str) or not isinstance(
            roles_raw, (list, tuple)
        ):
            raise AgentSpecError("AgentSpec.required_roles must be a sequence")
        metadata_raw = data.get("metadata") or {}
        if not isinstance(metadata_raw, Mapping):
            raise AgentSpecError("AgentSpec.metadata must be an object")
        limits_raw = data.get("limits")
        if limits_raw is not None and not isinstance(limits_raw, Mapping):
            raise AgentSpecError("AgentSpec.limits must be an object")
        return cls(
            agent_id=data.get("agent_id", ""),
            version=data.get("version", "1"),
            system_prompt=data.get("system_prompt", ""),
            tools=tuple(tools_raw),
            required_roles=tuple(roles_raw),
            model=data.get("model"),
            temperature=data.get("temperature"),
            limits=AgentLimits.from_dict(limits_raw),
            description=data.get("description", ""),
            metadata=dict(metadata_raw),
            output_schema=data.get("output_schema"),
        )


@dataclass(frozen=True)
class ResolvedAgent:
    """A validated spec plus the concrete values a session will be pinned to."""

    spec: AgentSpec
    system_prompt: str
    allowed_tools: tuple[str, ...]
    model: str | None
    temperature: float | None
    limits: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "limits", dict(self.limits or {}))

    def snapshot(self) -> dict[str, Any]:
        return {
            "spec": self.spec.to_dict(),
            "resolved": {
                "system_prompt": self.system_prompt,
                "allowed_tools": list(self.allowed_tools),
                "model": self.model,
                "temperature": self.temperature,
                "limits": dict(self.limits),
            },
        }

    @property
    def snapshot_hash(self) -> str:
        return hashlib.sha256(
            _canonical_json(self.snapshot()).encode("utf-8")
        ).hexdigest()

    def session_fields(self) -> dict[str, Any]:
        """Fields to pin onto a Session at creation time."""
        return {
            "system_prompt": self.system_prompt,
            "allowed_tools": list(self.allowed_tools),
            "agent_id": self.spec.agent_id,
            "agent_version": self.spec.version,
            "agent_spec": self.snapshot(),
            "agent_spec_hash": self.snapshot_hash,
        }


@dataclass(frozen=True)
class StoredAgentSpec:
    """A published AgentSpec row in the DB-backed catalog."""

    spec: AgentSpec
    status: str = "active"
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)
    created_by: str = ""

    def __post_init__(self) -> None:
        if self.status not in {"active", "disabled"}:
            raise AgentSpecError(
                f"invalid AgentSpec status: {self.status!r}",
                details={"status": self.status},
            )
        if not isinstance(self.created_by, str):
            raise AgentSpecError("StoredAgentSpec.created_by must be a string")

    def public_dict(self) -> dict[str, Any]:
        return {
            **self.spec.public_dict(),
            "status": self.status,
            "created_by": self.created_by,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass(frozen=True)
class TenantAgentPolicy:
    """Tenant allowlist snapshot.

    No grants means "legacy allow-all". Any grant (even disabled) activates the
    allowlist, so unknown agents are denied until explicitly granted.
    """

    grants: Mapping[str, TenantAgentGrant] = field(default_factory=dict)

    @classmethod
    def from_grants(cls, grants: Sequence[TenantAgentGrant]) -> "TenantAgentPolicy":
        return cls(grants={grant.agent_id: grant for grant in grants})

    @property
    def active(self) -> bool:
        return bool(self.grants)

    def is_allowed(self, agent_id: str, version: str) -> bool:
        if not self.active:
            return True
        grant = self.grants.get(agent_id)
        if grant is None or not grant.enabled:
            return False
        return not grant.versions or version in grant.versions

    def visible_versions(self, agent_id: str, versions: Sequence[str]) -> list[str]:
        if not self.active:
            return list(versions)
        grant = self.grants.get(agent_id)
        if grant is None or not grant.enabled:
            return []
        if not grant.versions:
            return list(versions)
        return [version for version in versions if version in grant.versions]


class AgentSpecRegistry:
    """In-process registry keyed by (agent_id, version).

    The newest registered version becomes the default for callers that omit a
    version. Sessions always pin the exact version they resolved.
    """

    def __init__(self) -> None:
        self._specs: dict[tuple[str, str], AgentSpec] = {}
        self._latest: dict[str, str] = {}

    def register(self, spec: AgentSpec) -> None:
        spec.validate()
        key = (spec.agent_id, spec.version)
        if key in self._specs:
            raise AgentSpecError(
                f"AgentSpec '{spec.agent_id}@{spec.version}' is already registered",
                details={"agent_id": spec.agent_id, "version": spec.version},
            )
        self._specs[key] = spec
        self._latest[spec.agent_id] = spec.version

    def register_many(self, specs: Sequence[AgentSpec]) -> None:
        for spec in specs:
            self.register(spec)

    def get(self, agent_id: str, version: str | None = None) -> AgentSpec:
        resolved_version = version or self._latest.get(agent_id)
        if resolved_version is None:
            raise AgentSpecNotFoundError(
                f"AgentSpec '{agent_id}' is not registered",
                details={"agent_id": agent_id},
            )
        spec = self._specs.get((agent_id, resolved_version))
        if spec is None:
            raise AgentSpecNotFoundError(
                f"AgentSpec '{agent_id}@{resolved_version}' is not registered",
                details={"agent_id": agent_id, "version": resolved_version},
            )
        return spec

    def latest_version(self, agent_id: str) -> str | None:
        return self._latest.get(agent_id)

    def contains(self, agent_id: str, version: str) -> bool:
        return (agent_id, version) in self._specs

    def versions(self, agent_id: str) -> list[AgentSpec]:
        """All registered versions for an agent, in registration order."""
        return [
            spec for (spec_id, _), spec in self._specs.items() if spec_id == agent_id
        ]

    def list_specs(self) -> list[AgentSpec]:
        return list(self._specs.values())

    def __len__(self) -> int:
        return len(self._specs)


def resolve_agent_spec(
    spec: AgentSpec,
    *,
    tool_registry: ToolRegistry,
    session_roles: Sequence[str] = (),
    default_model: str | None = None,
) -> ResolvedAgent:
    """Validate a spec against the running tool registry and caller roles."""
    spec.validate()
    unknown = [name for name in spec.tools if tool_registry.get(name) is None]
    if unknown:
        raise AgentSpecError(
            f"AgentSpec '{spec.agent_id}@{spec.version}' references unknown tools",
            code="AGENT_SPEC_UNKNOWN_TOOL",
            details={"agent_id": spec.agent_id, "unknown_tools": unknown},
        )
    if spec.required_roles:
        granted = set(spec.required_roles).intersection(session_roles)
        if not granted:
            raise AgentSpecRoleDeniedError(
                f"AgentSpec '{spec.agent_id}@{spec.version}' requires one of roles "
                f"{list(spec.required_roles)}",
                details={
                    "agent_id": spec.agent_id,
                    "required_roles": list(spec.required_roles),
                },
            )
    return ResolvedAgent(
        spec=spec,
        system_prompt=spec.system_prompt,
        allowed_tools=tuple(spec.tools),
        model=spec.model or default_model,
        temperature=spec.temperature,
        limits=spec.limits.to_dict(),
    )


def resolved_agent_from_session(session: Any) -> Mapping[str, Any]:
    """Return the pinned `resolved` section of a session snapshot, if any."""
    snapshot = getattr(session, "agent_spec", None)
    if not isinstance(snapshot, Mapping):
        return {}
    resolved = snapshot.get("resolved")
    return resolved if isinstance(resolved, Mapping) else {}


def load_agent_specs(group: str = "agent_harness.agents") -> list[AgentSpec]:
    """Load AgentSpec objects from installed entry points.

    An entry point may resolve to an AgentSpec, a list of AgentSpecs, or a
    callable returning either of those.
    """
    specs: list[AgentSpec] = []
    for entry in entry_points().select(group=group):
        loaded: Any = entry.load()
        value = (
            loaded()
            if callable(loaded) and not isinstance(loaded, AgentSpec)
            else loaded
        )
        candidates = value if isinstance(value, (list, tuple)) else [value]
        for candidate in candidates:
            if not isinstance(candidate, AgentSpec):
                raise AgentSpecError(
                    f"agent entry point '{entry.name}' must provide AgentSpec/"
                    f"list[AgentSpec], got {type(candidate)!r}",
                    details={"entry_point": entry.name},
                )
            specs.append(candidate)
    return specs
