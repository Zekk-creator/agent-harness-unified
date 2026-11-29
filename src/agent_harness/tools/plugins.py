"""Entry-point based plugin loading for the tool registry."""

from __future__ import annotations

from importlib.metadata import entry_points
from typing import Any

from agent_harness.tools.base import ToolSpec


def load_plugin_tools(group: str = "agent_harness.tools") -> list[ToolSpec]:
    """Load ToolSpec objects from ``agent_harness.tools`` entry points.

    An entry point may resolve to a ToolSpec, a list of ToolSpecs, or a
    callable returning either of those.
    """
    tools: list[ToolSpec] = []
    for entry in entry_points().select(group=group):
        loaded: Any = entry.load()
        value = loaded() if callable(loaded) and not isinstance(loaded, ToolSpec) else loaded
        candidates = value if isinstance(value, (list, tuple)) else [value]
        for candidate in candidates:
            if isinstance(candidate, ToolSpec):
                tools.append(candidate)
            else:
                raise TypeError(
                    f"plugin '{entry.name}' must provide ToolSpec/list[ToolSpec], got {type(candidate)!r}"
                )
    return tools
