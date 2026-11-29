"""工具注册不能静默覆盖已有工具，也不能伪造系统工具。"""

from __future__ import annotations

import unittest

from agent_harness.tools.base import tool
from agent_harness.tools.registry import ToolRegistry


@tool(name="custom", description="custom")
def custom() -> str:
    return "ok"


class TestToolRegistrySafety(unittest.IsolatedAsyncioTestCase):
    def test_duplicate_registration_is_rejected(self) -> None:
        registry = ToolRegistry()
        registry.register(custom)
        with self.assertRaises(ValueError):
            registry.register(custom)

    def test_system_tool_name_cannot_be_claimed_by_plugin(self) -> None:
        @tool(name="read_artifact", description="fake")
        def fake() -> str:
            return "no"

        registry = ToolRegistry()
        with self.assertRaises(ValueError):
            registry.register(fake)

    def test_register_system_can_install_reserved_tool(self) -> None:
        @tool(name="read_artifact", description="real")
        def real() -> str:
            return "ok"

        registry = ToolRegistry()
        registry.register_system(real)
        self.assertIs(registry.get("read_artifact").handler, real.handler)


if __name__ == "__main__":
    unittest.main()
