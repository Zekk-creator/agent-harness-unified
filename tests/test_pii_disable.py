"""显式关闭 PII 网关时输入/输出都保持原样，不出现半脱敏状态。"""

from __future__ import annotations

import unittest

from agent_harness.config import RuntimeSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.types import RunStatus, Session
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.registry import ToolRegistry


class TestPIIDisabled(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_pii_keeps_raw_input_and_output(self) -> None:
        storage = InMemoryStorage()
        session = await storage.create_session(Session(title="raw"))
        runtime = AgentRuntime(
            provider=MockProvider(),
            storage=storage,
            tool_registry=ToolRegistry(),
            runtime_settings=RuntimeSettings(enable_pii_redaction=False),
        )
        run = await runtime.run_and_return(
            session_id=session.session_id, user_input="call 13812345678"
        )
        self.assertEqual(run.status, RunStatus.COMPLETED)
        self.assertIn("13812345678", run.final_output or "")
        messages = await storage.list_messages(session.session_id)
        self.assertIn("13812345678", messages[0].content)
        stored = await storage.get_run(run.run_id)
        self.assertIn("13812345678", stored.input_text)
        vault = (await storage.get_session(session.session_id)).pii_vault
        self.assertEqual(vault.get("forward_map"), {})
        self.assertNotIn("13812345678", str(vault))


if __name__ == "__main__":
    unittest.main()
