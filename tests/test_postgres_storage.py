"""Tests for PostgreSQL SQL schema and PostgresStorage asyncpg persistence logic."""

from __future__ import annotations

import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from agent_harness.core.errors import ConcurrencyConflictError
from agent_harness.core.types import (
    Checkpoint,
    Message,
    Role,
    RunState,
    RunStatus,
    Session,
    utc_now,
)
from agent_harness.storage.postgres import PostgresStorage


class _FakeTransaction:
    async def __aenter__(self) -> "_FakeTransaction":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None


class _FakeConn:
    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.fetchrow_results: list[Any] = []
        self.fetchval_results: list[Any] = []
        self.fetch_results: list[Any] = []

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()

    async def execute(self, sql: str, *args: Any) -> str:
        self.executed.append((sql.strip(), args))
        return "OK"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.executed.append((sql.strip(), args))
        return self.fetchval_results.pop(0) if self.fetchval_results else 1

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.executed.append((sql.strip(), args))
        return self.fetchrow_results.pop(0) if self.fetchrow_results else None

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.executed.append((sql.strip(), args))
        return self.fetch_results.pop(0) if self.fetch_results else []


class _FakePool:
    def __init__(self, conn: _FakeConn) -> None:
        self.conn = conn

    @asynccontextmanager
    async def acquire(self) -> Any:
        yield self.conn

    async def close(self) -> None:
        return None


class TestPostgresStorage(unittest.IsolatedAsyncioTestCase):
    def test_migration_sql_defines_all_core_tables(self) -> None:
        migrations_dir = Path(__file__).resolve().parents[1] / "migrations"
        sql = "\n".join(
            path.read_text(encoding="utf-8") for path in sorted(migrations_dir.glob("*.sql"))
        )
        for table in [
            "harness_sessions",
            "harness_runs",
            "harness_messages",
            "harness_checkpoints",
            "harness_approvals",
            "harness_trace_spans",
            "harness_artifacts",
            "harness_tool_invocations",
            "harness_api_keys",
            "harness_tenant_quotas",
            "harness_tenant_usage",
            "harness_rate_limit_windows",
            "harness_idempotency_keys",
            "harness_run_events",
        ]:
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {table}", sql)
        self.assertIn("idx_harness_messages_session_seq_unique", sql)
        self.assertIn("allowed_tools", sql)
        self.assertIn("user_roles", sql)
        self.assertIn("pii_vault", sql)

    async def test_postgres_storage_session_run_optimistic_lock_and_checkpoint(self) -> None:
        conn = _FakeConn()
        pool = _FakePool(conn)
        storage = PostgresStorage("postgresql://harness:harness@localhost/test", pool=pool)

        self.assertTrue(await storage.healthcheck())

        sess = Session(session_id="sess_pg_1", tenant_id="acme", user_id="u1", title="PG Test")
        await storage.create_session(sess)
        self.assertIn("INSERT INTO harness_sessions", conn.executed[-1][0])

        await storage.append_message(
            sess.session_id,
            Message(role=Role.USER, content="hello"),
            run_id="run_pg_1",
        )
        self.assertTrue(
            any("pg_advisory_xact_lock" in sql for sql, _ in conn.executed),
            "append_message 必须先用会话级 advisory lock 串行化 seq 分配",
        )

        # Test optimistic lock success
        run = RunState(run_id="run_pg_1", session_id="sess_pg_1", status=RunStatus.RUNNING, version=1)
        await storage.create_run(run)
        conn.fetchrow_results.append({"version": 2})
        updated = await storage.update_run(run, expected_version=1)
        self.assertEqual(updated.version, 2)

        # Test optimistic lock conflict (DB returns no row)
        conn.fetchrow_results.append(None)
        with self.assertRaises(ConcurrencyConflictError):
            await storage.update_run(updated, expected_version=1)

        # Test checkpoint upsert
        ckpt = Checkpoint(
            run_id="run_pg_1",
            session_id="sess_pg_1",
            step=1,
            status=RunStatus.RUNNING,
            state={"step": 1},
            created_at=utc_now(),
        )
        await storage.save_checkpoint(ckpt)
        self.assertIn("ON CONFLICT (run_id, step) DO UPDATE", conn.executed[-1][0])

        # Test migration execution
        migrations_dir = Path(__file__).resolve().parents[1] / "migrations"
        applied = await storage.apply_migrations(migrations_dir)
        self.assertEqual(
            applied,
            [
                "001_init.sql",
                "002_message_seq_unique.sql",
                "003_session_tool_governance.sql",
                "004_session_pii_vault.sql",
                "005_artifacts.sql",
                "006_tool_invocations.sql",
                "007_api_keys.sql",
                "008_run_cancellation.sql",
                "009_tenant_quotas.sql",
                "010_idempotency_keys.sql",
                "011_run_leases.sql",
                "012_data_lifecycle_indexes.sql",
                "013_approval_workflow.sql",
                "014_rls_tenant_isolation.sql",
                "015_run_lease_token.sql",
                "016_agent_spec_sessions.sql",
                "017_tenant_agent_allowlist.sql",
                "018_agent_spec_catalog.sql",
                "019_run_events.sql",
                "020_approval_requester_subject.sql",
                "021_redact_run_events.sql",
            ],
        )


if __name__ == "__main__":
    unittest.main()
