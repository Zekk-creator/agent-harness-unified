"""PII vault 落盘加密与 final_output 出口还原回归测试。"""

from __future__ import annotations

import json
import unittest

from pydantic import BaseModel, Field

from agent_harness.config import RuntimeSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.pii import VaultCipher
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
from agent_harness.tools.base import tool
from agent_harness.tools.registry import ToolRegistry


class PhoneArgs(BaseModel):
    phone: str = Field(..., pattern=r"^1[3-9]\d{9}$")


class TestVaultCipher(unittest.TestCase):
    def test_encrypt_decrypt_and_legacy_plaintext(self) -> None:
        cipher = VaultCipher("unit-test-secret")
        vault = {
            "forward_map": {"13812345678": "[PHONE_1]"},
            "reverse_map": {"[PHONE_1]": "13812345678"},
            "counters": {"PHONE": 1},
        }
        encrypted = cipher.encrypt(vault)
        self.assertIn("__vault_enc__", encrypted)
        self.assertNotIn("13812345678", json.dumps(encrypted, ensure_ascii=False))
        self.assertEqual(cipher.decrypt(encrypted), vault)

        plaintext = {"forward_map": {}, "reverse_map": {}, "counters": {}}
        self.assertEqual(cipher.decrypt(plaintext), plaintext)

        with self.assertRaises(ValueError):
            VaultCipher("wrong-secret").decrypt(encrypted)


class TestVaultEncryptionEndToEnd(unittest.IsolatedAsyncioTestCase):
    async def test_vault_encrypted_at_rest_and_final_output_rendered(self) -> None:
        @tool(
            name="refund",
            args_schema=PhoneArgs,
            risk_level=RiskLevel.HIGH,
            requires_approval=True,
        )
        async def refund(args: PhoneArgs, ctx) -> str:
            return f"已为 {args.phone} 退款"

        registry = ToolRegistry()
        registry.register(refund)
        storage = InMemoryStorage()
        session = await storage.create_session(
            Session(title="vault-enc", allowed_tools=["refund"], user_roles=("ops",))
        )
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(
                            id="c_refund",
                            name="refund",
                            arguments={"phone": "[PHONE_1]"},
                        )
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="已为 [PHONE_1] 退款", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=registry,
            runtime_settings=RuntimeSettings(
                secret_key="e2e-secret", max_total_tokens=100000
            ),
        )

        paused = await runtime.run_and_return(
            session_id=session.session_id,
            user_input="给 13812345678 退款",
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)

        at_rest = await storage.get_run(paused.run_id)
        self.assertIsNotNone(at_rest)
        self.assertEqual(at_rest.input_text, "给 [PHONE_1] 退款")
        self.assertNotIn("13812345678", at_rest.input_text)
        checkpoints = await storage.list_checkpoints(paused.run_id)
        self.assertGreater(len(checkpoints), 0)
        for checkpoint in checkpoints:
            self.assertNotIn(
                "13812345678", json.dumps(checkpoint.state, ensure_ascii=False)
            )

        stored = await storage.get_session(session.session_id)
        self.assertIsNotNone(stored)
        self.assertIn("__vault_enc__", stored.pii_vault)
        stored_blob = json.dumps(stored.pii_vault, ensure_ascii=False)
        self.assertNotIn("13812345678", stored_blob)

        cipher = VaultCipher("e2e-secret")
        decrypted = cipher.decrypt(stored.pii_vault)
        self.assertEqual(decrypted["forward_map"]["13812345678"], "[PHONE_1]")

        approvals = await storage.list_approvals(run_id=paused.run_id)
        preview = await runtime.preview_approval_arguments(approvals[0].approval_id)
        self.assertEqual(preview, {"phone": "13812345678"})

        resumed = await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="alice"),
        )
        self.assertEqual(resumed.status, RunStatus.COMPLETED)
        self.assertEqual(resumed.final_output, "已为 13812345678 退款")

        db_run = await storage.get_run(paused.run_id)
        self.assertIsNotNone(db_run)
        self.assertEqual(db_run.final_output, "已为 [PHONE_1] 退款")
        self.assertNotIn("13812345678", db_run.final_output or "")

        rendered = await runtime.render_run_state(db_run)
        self.assertEqual(rendered.final_output, "已为 13812345678 退款")
        self.assertEqual(rendered.input_text, "给 13812345678 退款")


if __name__ == "__main__":
    unittest.main()
