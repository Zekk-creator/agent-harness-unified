"""PII vault 双向还原回归测试：脱敏、工具执行前还原、审批预览、落盘与重启恢复。"""

from __future__ import annotations

import json
import unittest

from pydantic import BaseModel, Field

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.pii import PIIVault, PIISanitizer
from agent_harness.core.types import (
    ApprovalDecision,
    RiskLevel,
    RunStatus,
    Session,
    ToolCall,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool
from agent_harness.tools.registry import ToolRegistry


class RefundArgs(BaseModel):
    phone: str = Field(..., pattern=r"^1[3-9]\d{9}$")
    amount: float = 100.0


class TestPIISanitizer(unittest.TestCase):
    def test_placeholders_are_stable_and_roundtrip(self) -> None:
        sanitizer = PIISanitizer()
        vault = PIIVault()
        text = "张三 13812345678 身份证 110101199001011234 邮箱 alice@example.com"

        masked = sanitizer.sanitize_text(text, vault)
        self.assertIn("[PHONE_1]", masked)
        self.assertIn("[ID_CARD_1]", masked)
        self.assertIn("[EMAIL_1]", masked)
        self.assertEqual(masked, sanitizer.sanitize_text(text, vault))
        self.assertEqual(sanitizer.restore_text(masked, vault), text)

        restored_payload = sanitizer.restore_payload(
            {"phone": "[PHONE_1]", "note": "[EMAIL_1]"}, vault
        )
        self.assertEqual(
            restored_payload,
            {"phone": "13812345678", "note": "alice@example.com"},
        )

        reloaded = PIIVault.from_dict(vault.to_dict())
        self.assertEqual(reloaded.reverse_map["[PHONE_1]"], "13812345678")


class TestPIIEndToEnd(unittest.IsolatedAsyncioTestCase):
    async def test_pii_roundtrip_through_tool_and_approval(self) -> None:
        seen: dict[str, object] = {}

        @tool(
            name="refund",
            args_schema=RefundArgs,
            risk_level=RiskLevel.HIGH,
            requires_approval=True,
        )
        async def refund(args: RefundArgs, ctx: ToolContext) -> str:
            seen["phone"] = args.phone
            seen["tenant"] = ctx.tenant_id
            return f"已为 {args.phone} 退款 {args.amount}"

        registry = ToolRegistry()
        registry.register(refund)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="PII", allowed_tools=["refund"], user_roles=("ops",))
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="c_refund",
                            name="refund",
                            arguments={"phone": "[PHONE_1]", "amount": 100.0},
                        )
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="已为 [PHONE_1] 退款 100.0", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=registry,
        )

        paused = await runtime.run_and_return(
            session_id=session.session_id,
            user_input="给 13812345678 退款 100 元",
        )

        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)
        approvals = await storage.list_approvals(run_id=paused.run_id)
        self.assertEqual(len(approvals), 1)
        self.assertEqual(approvals[0].arguments, {"phone": "[PHONE_1]", "amount": 100.0})

        preview = await runtime.preview_approval_arguments(approvals[0].approval_id)
        self.assertEqual(preview, {"phone": "13812345678", "amount": 100.0})

        stored_session = await storage.get_session(session.session_id)
        self.assertIsNotNone(stored_session)
        vault = PIIVault.from_dict(stored_session.pii_vault)
        self.assertEqual(vault.forward_map["13812345678"], "[PHONE_1]")

        # 模拟进程重启：用新的 runtime 从同一个存储恢复并批准
        restarted = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=registry,
        )
        resumed = await restarted.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )

        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(seen["phone"], "13812345678")
        self.assertEqual(seen["tenant"], "default")
        self.assertEqual(resumed.final_output, "已为 13812345678 退款 100.0")

        messages = await storage.list_messages(session.session_id)
        serialized = json.dumps([m.to_dict() for m in messages], ensure_ascii=False)
        self.assertNotIn("13812345678", serialized, "消息轨迹里不应出现明文手机号")


class TestPIICustomMiddleware(unittest.IsolatedAsyncioTestCase):
    async def test_custom_middleware_list_still_gets_pii_gateway(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="custom-pii"))
        runtime = AgentRuntime(
            provider=MockProvider(),
            storage=storage,
            tool_registry=ToolRegistry(),
            middlewares=[],
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="call 13812345678"
        )
        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertIn("13812345678", run.final_output or "")
        messages = await storage.list_messages(session.session_id)
        serialized = json.dumps([m.to_dict() for m in messages], ensure_ascii=False)
        self.assertNotIn("13812345678", serialized)


if __name__ == "__main__":
    unittest.main()
