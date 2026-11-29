"""配置校验：非法值快速失败，生产环境不安全默认给出告警。"""

from __future__ import annotations

import logging
import unittest

from agent_harness.config import HarnessSettings, RuntimeSettings
from agent_harness.server.deps import build_container


class TestConfigValidation(unittest.TestCase):
    def test_invalid_storage_or_provider_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            HarnessSettings(storage_backend="bogus").validate()
        with self.assertRaises(ValueError):
            HarnessSettings(provider="bogus").validate()

    def test_impossible_worker_and_budget_values_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            HarnessSettings(worker_concurrency=0).validate()
        with self.assertRaises(ValueError):
            HarnessSettings(worker_heartbeat_interval_seconds=400).validate()
        with self.assertRaises(ValueError):
            HarnessSettings(runtime=RuntimeSettings(max_steps=0)).validate()

    def test_build_container_validates_direct_settings(self) -> None:
        with self.assertRaises(ValueError):
            build_container(HarnessSettings(storage_backend="bogus"))

    def test_production_requires_auth_and_warns_on_rls(self) -> None:
        with self.assertRaises(ValueError):
            HarnessSettings(
                env="production", storage_backend="memory", provider="mock"
            ).validate()
        settings = HarnessSettings(
            env="production",
            storage_backend="memory",
            provider="mock",
            auth_required=True,
            runtime=RuntimeSettings(secret_key="x" * 32),
        )
        logger = logging.getLogger("agent_harness.config")
        records: list[logging.LogRecord] = []

        class Capture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                records.append(record)

        handler = Capture(level=logging.WARNING)
        logger.addHandler(handler)
        try:
            settings.validate()
        finally:
            logger.removeHandler(handler)
        messages = "\n".join(record.getMessage() for record in records)
        self.assertIn("RLS is bypassed", messages)


if __name__ == "__main__":
    unittest.main()
