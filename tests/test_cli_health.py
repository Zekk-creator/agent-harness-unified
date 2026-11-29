"""CLI run/doctor/rls-setup registration smoke tests."""

from __future__ import annotations

import unittest

from click.testing import CliRunner

from agent_harness.cli import cli

ENV = {
    "HARNESS_STORAGE_BACKEND": "memory",
    "HARNESS_PROVIDER": "mock",
    "HARNESS_WORKER_ENABLED": "false",
    "HARNESS_MAINTENANCE_ENABLED": "false",
    "HARNESS_AUTH_REQUIRED": "false",
}


class TestCLIHealth(unittest.TestCase):
    def test_doctor_checks_memory_storage(self) -> None:
        result = CliRunner().invoke(cli, ["doctor"], env=ENV)
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn("Storage Health", result.output)
        self.assertIn("ok", result.output)

    def test_run_accepts_tenant_and_user(self) -> None:
        result = CliRunner().invoke(
            cli,
            ["run", "--tenant", "acme", "--user", "alice", "--json-output", "hello"],
            env=ENV,
        )
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('"status": "completed"', result.output)

    def test_rls_setup_command_is_registered_at_help_time(self) -> None:
        result = CliRunner().invoke(cli, ["--help"], env=ENV)
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn("rls-setup", result.output)


if __name__ == "__main__":
    unittest.main()
