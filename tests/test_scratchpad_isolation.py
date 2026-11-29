"""内置 scratchpad 必须按 tenant/session/user 隔离。"""

from __future__ import annotations

import unittest

from agent_harness.core.types import ToolCall
from agent_harness.tools.base import ToolContext
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolExecutor, ToolRegistry


class TestScratchpadIsolation(unittest.IsolatedAsyncioTestCase):
    async def test_same_scope_reads_value(self) -> None:
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        executor = ToolExecutor(registry)
        ctx = ToolContext(tenant_id="tenant-a", session_id="s-a", user_id="alice")

        saved = await executor.execute(
            ToolCall(
                id="set-1",
                name="scratchpad_set",
                arguments={"key": "note", "value": "alice-private"},
            ),
            context=ctx,
        )
        self.assertTrue(saved.ok, saved.output)

        loaded = await executor.execute(
            ToolCall(id="get-1", name="scratchpad_get", arguments={"key": "note"}),
            context=ctx,
        )
        self.assertTrue(loaded.ok, loaded.output)
        self.assertIn("alice-private", loaded.output)

    async def test_other_tenant_session_or_user_cannot_read_value(self) -> None:
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        executor = ToolExecutor(registry)
        alice = ToolContext(tenant_id="tenant-a", session_id="s-a", user_id="alice")
        await executor.execute(
            ToolCall(
                id="set-1",
                name="scratchpad_set",
                arguments={"key": "note", "value": "alice-private"},
            ),
            context=alice,
        )

        scopes = [
            ToolContext(tenant_id="tenant-b", session_id="s-a", user_id="alice"),
            ToolContext(tenant_id="tenant-a", session_id="s-b", user_id="alice"),
            ToolContext(tenant_id="tenant-a", session_id="s-a", user_id="bob"),
        ]
        for index, scope in enumerate(scopes):
            loaded = await executor.execute(
                ToolCall(
                    id=f"get-{index}",
                    name="scratchpad_get",
                    arguments={"key": "note"},
                ),
                context=scope,
            )
            self.assertTrue(loaded.ok, loaded.output)
            self.assertIn('"found": false', loaded.output)
            self.assertNotIn("alice-private", loaded.output)

    def test_schema_does_not_expose_context_as_model_argument(self) -> None:
        tools = {spec.name: spec for spec in create_default_tools()}
        for name in ("scratchpad_set", "scratchpad_get"):
            schema = tools[name].to_openai_tool()["function"]["parameters"]
            self.assertNotIn("ctx", schema.get("properties", {}))


if __name__ == "__main__":
    unittest.main()
