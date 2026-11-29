"""Entry-point 插件加载测试。"""

from __future__ import annotations

import unittest
from unittest.mock import patch

from agent_harness.tools.base import ToolSpec, tool
from agent_harness.tools.plugins import load_plugin_tools


@tool(name="plugin_echo", description="echo")
def plugin_echo(text: str) -> str:
    return text


class FakeEntryPoint:
    name = "fake"

    def __init__(self, value):
        self._value = value

    def load(self):
        return self._value


class FakeEntryPoints:
    def __init__(self, entries):
        self._entries = entries

    def select(self, *, group: str):
        return self._entries


class TestPluginLoader(unittest.TestCase):
    def test_loads_specs_and_callables(self) -> None:
        entries = FakeEntryPoints(
            [
                FakeEntryPoint(plugin_echo),
                FakeEntryPoint(lambda: [plugin_echo]),
            ]
        )
        with patch("agent_harness.tools.plugins.entry_points", return_value=entries):
            tools = load_plugin_tools()
        self.assertEqual(len(tools), 2)
        self.assertTrue(all(isinstance(item, ToolSpec) for item in tools))

    def test_rejects_invalid_plugin(self) -> None:
        entries = FakeEntryPoints([FakeEntryPoint(object())])
        with patch("agent_harness.tools.plugins.entry_points", return_value=entries):
            with self.assertRaises(TypeError):
                load_plugin_tools()


if __name__ == "__main__":
    unittest.main()
