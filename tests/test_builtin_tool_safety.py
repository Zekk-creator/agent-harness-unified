"""内置计算器的输入/指数/数值边界。"""

from __future__ import annotations

import unittest

from agent_harness.core.types import ToolCall
from agent_harness.tools.base import ToolContext
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolExecutor, ToolRegistry


class TestCalculatorSafety(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        self.executor = ToolExecutor(registry)
        self.ctx = ToolContext(tenant_id="t", session_id="s", user_id="u")

    async def _eval(self, expression: str):
        return await self.executor.execute(
            ToolCall(id="c", name="calculator", arguments={"expression": expression}),
            context=self.ctx,
        )

    async def test_normal_arithmetic(self) -> None:
        result = await self._eval("(12 + 8) * 3.5")
        self.assertTrue(result.ok, result.output)
        self.assertIn("70", result.output)

    async def test_long_expression_is_rejected(self) -> None:
        result = await self._eval("1+" * 150 + "1")
        self.assertFalse(result.ok)
        self.assertIn("too long", result.output)

    async def test_large_exponent_is_rejected_without_hanging(self) -> None:
        result = await self._eval("9**9**9")
        self.assertFalse(result.ok)
        self.assertIn("Exponent is too large", result.output)

    async def test_non_finite_or_division_by_zero_is_rejected(self) -> None:
        result = await self._eval("1/0")
        self.assertFalse(result.ok)
        self.assertIn("ZeroDivisionError", result.output)


if __name__ == "__main__":
    unittest.main()
