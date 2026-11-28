"""工具治理层回归测试：Pydantic 校验、白名单、RBAC 与上下文注入。"""

from __future__ import annotations

import json
import unittest

from pydantic import BaseModel, Field

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import RunStatus, Session, ToolCall
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolExecutor, ToolRegistry


class PhoneArgs(BaseModel):
    phone: str = Field(..., pattern=r"^1[3-9]\d{9}$", description="11 位手机号")
    note: str = "n/a"


class TestToolGovernance(unittest.IsolatedAsyncioTestCase):
    async def test_pydantic_args_validated_and_context_injected(self) -> None:
        seen: dict[str, object] = {}

        @tool(name="lookup", args_schema=PhoneArgs)
        async def lookup(args: PhoneArgs, ctx: ToolContext) -> str:
            seen["args"] = args
            seen["ctx"] = ctx
            return f"looked up {args.phone}"

        registry = ToolRegistry()
        registry.register(lookup)
        executor = ToolExecutor(registry)
        ctx = ToolContext(
            session_id="s1",
            run_id="r1",
            tenant_id="acme",
            user_id="u1",
            roles=("user",),
        )

        invalid = await executor.execute(
            ToolCall(id="bad", name="lookup", arguments={"phone": "not-a-phone"}),
            context=ctx,
        )
        self.assertFalse(invalid.ok)
        self.assertEqual(invalid.error, "INVALID_ARGUMENTS")
        self.assertNotIn("args", seen, "参数校验失败时不应调用业务 handler")

        valid = await executor.execute(
            ToolCall(id="good", name="lookup", arguments={"phone": "13800000000"}),
            context=ctx,
        )
        self.assertTrue(valid.ok)
        self.assertEqual(seen["args"].phone, "13800000000")
        self.assertIs(seen["ctx"], ctx)
        self.assertEqual(seen["ctx"].tenant_id, "acme")

        schema_json = json.dumps(lookup.to_openai_tool(), ensure_ascii=False)
        self.assertIn("pattern", schema_json)

    async def test_whitelist_filters_schema_and_blocks_execution(self) -> None:
        @tool(name="tool_a")
        async def tool_a(value: str) -> str:
            return f"a:{value}"

        @tool(name="tool_b")
        async def tool_b(value: str) -> str:
            return f"b:{value}"

        registry = ToolRegistry()
        registry.register_many([tool_a, tool_b])
        executor = ToolExecutor(registry)

        exposed = [item["function"]["name"] for item in registry.to_openai_tools(["tool_a"])]
        self.assertEqual(exposed, ["tool_a"])

        denied = await executor.execute(
            ToolCall(id="c1", name="tool_b", arguments={"value": "x"}),
            allowed_tools=["tool_a"],
        )
        self.assertFalse(denied.ok)
        self.assertEqual(denied.error, "TOOL_NOT_ALLOWED")

        allowed = await executor.execute(
            ToolCall(id="c2", name="tool_b", arguments={"value": "x"}),
            allowed_tools=None,
        )
        self.assertTrue(allowed.ok)

    async def test_rbac_required_roles(self) -> None:
        @tool(name="admin_tool", required_roles=("admin",))
        async def admin_tool(value: str) -> str:
            return f"done:{value}"

        registry = ToolRegistry()
        registry.register(admin_tool)
        executor = ToolExecutor(registry)

        as_user = await executor.execute(
            ToolCall(id="c1", name="admin_tool", arguments={"value": "x"}),
            context=ToolContext(roles=("user",)),
        )
        self.assertFalse(as_user.ok)
        self.assertEqual(as_user.error, "FORBIDDEN")

        as_admin = await executor.execute(
            ToolCall(id="c2", name="admin_tool", arguments={"value": "x"}),
            context=ToolContext(roles=("admin",)),
        )
        self.assertTrue(as_admin.ok)

        no_context = await executor.execute(
            ToolCall(id="c3", name="admin_tool", arguments={"value": "x"}),
        )
        self.assertFalse(no_context.ok)
        self.assertEqual(no_context.error, "FORBIDDEN")

    async def test_engine_session_whitelist_filters_and_blocks_calls(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="Governance", allowed_tools=["calculator"], user_roles=("ops",))
        )
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="c_admin",
                            name="execute_admin_action",
                            arguments={"target": "cache", "action": "flush"},
                        )
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="done", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=registry,
        )

        run = await runtime.run_and_return(
            session_id=session.session_id,
            user_input="flush the cache",
        )

        self.assertEqual(run.status, RunStatus.COMPLETED)
        exposed = {item["function"]["name"] for item in provider.recorded_requests[0].tools}
        self.assertEqual(exposed, {"calculator", "read_artifact"})

        approvals = await storage.list_approvals(run_id=run.run_id)
        self.assertEqual(approvals, [], "未授权工具不应进入 HITL 审批")

        messages = await storage.list_messages(session.session_id)
        tool_messages = [msg for msg in messages if msg.role.value == "tool"]
        self.assertEqual(len(tool_messages), 1)
        self.assertIn("not allowed", tool_messages[0].content)


if __name__ == "__main__":
    unittest.main()
