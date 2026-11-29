"""Tests for ContextManager compaction/truncation and Middleware guardrails."""

from __future__ import annotations

import unittest

from agent_harness.core.context import ContextManager
from agent_harness.core.errors import GuardrailViolationError
from agent_harness.core.middleware import (
    MiddlewareContext,
    PIIRedactionMiddleware,
    PolicyGuardrailMiddleware,
)
from agent_harness.core.types import Message, Role, RunState, ToolCall, ToolResult


class TestContextAndMiddleware(unittest.IsolatedAsyncioTestCase):
    def test_context_compaction_keeps_pinned_and_tool_pairs_intact(self) -> None:
        cm = ContextManager(max_context_tokens=620, tool_output_max_chars=200)
        history = [
            Message(role=Role.USER, content="Pinned SLA rule: always reply in JSON.", pinned=True),
            Message(role=Role.USER, content="Old message " + ("x" * 3200)),
            Message(
                role=Role.ASSISTANT,
                content="Calling tool",
                tool_calls=[ToolCall(id="tc_old", name="calculator", arguments={"expression": "1+1"})],
            ),
            Message(role=Role.TOOL, name="calculator", tool_call_id="tc_old", content="2"),
            Message(role=Role.USER, content="Latest user question"),
        ]
        snapshot = cm.build_context(system_prompt="System base.", history=history)
        contents = [m.content for m in snapshot.messages]

        self.assertTrue(any("Pinned SLA rule" in c for c in contents))
        self.assertEqual(snapshot.messages[-1].content, "Latest user question")
        self.assertGreater(snapshot.compacted_count, 0)

        # Ensure no orphaned tool message exists without a preceding assistant tool_calls message
        for idx, msg in enumerate(snapshot.messages):
            if msg.role == Role.TOOL:
                self.assertGreater(idx, 0)
                self.assertEqual(snapshot.messages[idx - 1].role, Role.ASSISTANT)
                self.assertTrue(snapshot.messages[idx - 1].tool_calls)

    def test_context_repairs_missing_and_orphan_tool_messages(self) -> None:
        cm = ContextManager(max_context_tokens=4000)
        history = [
            Message(
                role=Role.ASSISTANT,
                content="calling",
                tool_calls=[
                    ToolCall(id="tc_missing", name="calculator", arguments={"expression": "1+1"})
                ],
            ),
            Message(role=Role.TOOL, name="calculator", tool_call_id="tc_orphan", content="orphan"),
            Message(role=Role.USER, content="continue"),
        ]
        snapshot = cm.build_context(system_prompt="sys", history=history)
        tools = [m for m in snapshot.messages if m.role == Role.TOOL]
        self.assertEqual(len(tools), 1)
        self.assertEqual(tools[0].tool_call_id, "tc_missing")
        self.assertTrue(tools[0].metadata.get("synthetic"))
        self.assertNotIn("tc_orphan", [m.tool_call_id for m in tools])

    def test_tool_output_truncation(self) -> None:
        cm = ContextManager(tool_output_max_chars=100)
        big = "A" * 80 + "B" * 200 + "C" * 80
        truncated, was_truncated = cm.truncate_tool_output(big)
        self.assertTrue(was_truncated)
        self.assertIn("truncated", truncated)
        self.assertTrue(truncated.startswith("A" * 50))
        self.assertTrue(truncated.endswith("C" * 20))

    async def test_pii_redaction_middleware(self) -> None:
        mw = PIIRedactionMiddleware()
        ctx = MiddlewareContext(run_state=RunState(session_id="s1"), step=1)
        msgs = [
            Message(
                role=Role.USER,
                content="Contact alice@example.com or 13812345678 with key sk-proj1234567890abcdef",
            )
        ]
        out = await mw.before_model(ctx, msgs)
        user_out = next(message for message in out if message.role == Role.USER)
        self.assertIn("[EMAIL_1]", user_out.content)
        self.assertIn("[PHONE_1]", user_out.content)
        self.assertIn("[REDACTED_API_KEY]", user_out.content)
        self.assertNotIn("alice@example.com", user_out.content)
        self.assertEqual(ctx.pii_vault.forward_map["alice@example.com"], "[EMAIL_1]")
        self.assertEqual(ctx.pii_vault.forward_map["13812345678"], "[PHONE_1]")
        self.assertTrue(any("隐私占位符约定" in msg.content for msg in out))

        tool_res = await mw.after_tool(
            ctx,
            ToolCall(id="t1", name="fetch", arguments={}),
            ToolResult(tool_call_id="t1", tool_name="fetch", output="Bearer abcdefghijklmnopqrstuvwx"),
        )
        self.assertIn("[REDACTED_TOKEN]", tool_res.output)

    async def test_policy_guardrail_blocks_dangerous_input_and_tool(self) -> None:
        mw = PolicyGuardrailMiddleware(blocked_tools={"shell_exec"})
        ctx = MiddlewareContext(run_state=RunState(session_id="s1"), step=1)

        with self.assertRaises(GuardrailViolationError):
            await mw.before_model(
                ctx,
                [Message(role=Role.USER, content="Please run DROP DATABASE production;")],
            )

        with self.assertRaises(GuardrailViolationError):
            await mw.before_tool(
                ctx,
                ToolCall(id="t2", name="shell_exec", arguments={"cmd": "ls"}),
            )


if __name__ == "__main__":
    unittest.main()
