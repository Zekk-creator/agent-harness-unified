"""Migration tracking: first run applies all files; second run is a no-op."""

from __future__ import annotations

import asyncio
import os
import shutil
import tempfile
import unittest
import uuid
from pathlib import Path

import asyncpg

from agent_harness.core.errors import HarnessError
from agent_harness.core.types import RunState, RunStatus, Session
from agent_harness.storage.postgres import PostgresStorage

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5433/postgres"
MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


class TestMigrationReplay(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.dsn = os.getenv("HARNESS_TEST_PG_DSN", DEFAULT_DSN)
        self.schema = f"harness_mig_{uuid.uuid4().hex[:8]}"
        try:
            admin = await asyncio.wait_for(asyncpg.connect(self.dsn), timeout=2.0)
        except Exception as exc:
            self.skipTest(f"PostgreSQL 不可用 ({self.dsn}): {exc}")
            return
        try:
            await admin.execute(f'CREATE SCHEMA "{self.schema}"')
        finally:
            await admin.close()

        self.pool = await asyncpg.create_pool(
            self.dsn,
            min_size=1,
            max_size=2,
            server_settings={"search_path": f'"{self.schema}"'},
        )
        self.storage = PostgresStorage(self.dsn, pool=self.pool)

    async def asyncTearDown(self) -> None:
        pool = getattr(self, "pool", None)
        if pool is not None:
            await pool.close()
        schema = getattr(self, "schema", None)
        if schema:
            admin = await asyncpg.connect(self.dsn)
            try:
                await admin.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            finally:
                await admin.close()

    async def test_missing_migrations_never_reports_ready(self) -> None:
        self.assertFalse(await self.storage.healthcheck())
        with tempfile.TemporaryDirectory() as empty:
            with self.assertRaises(HarnessError) as raised:
                await self.storage.apply_migrations(empty)
        self.assertEqual(raised.exception.code, "MIGRATIONS_NOT_FOUND")
        await self.storage.apply_migrations(MIGRATIONS_DIR)
        self.assertTrue(await self.storage.healthcheck())

    async def test_migrations_are_applied_once_and_tracked(self) -> None:
        first = await self.storage.apply_migrations(MIGRATIONS_DIR)
        second = await self.storage.apply_migrations(MIGRATIONS_DIR)
        self.assertEqual(len(first), 21)
        self.assertEqual(second, [])
        self.assertIn("014_rls_tenant_isolation.sql", first)
        self.assertIn("015_run_lease_token.sql", first)
        self.assertIn("016_agent_spec_sessions.sql", first)
        self.assertIn("017_tenant_agent_allowlist.sql", first)
        self.assertIn("018_agent_spec_catalog.sql", first)

        async with self.pool.acquire() as conn:
            columns = {
                row["column_name"]
                for row in await conn.fetch(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = $1 AND table_name = 'harness_runs'",
                    self.schema,
                )
            }
            policies = await conn.fetchval(
                "SELECT COUNT(*) FROM pg_policies WHERE schemaname = $1",
                self.schema,
            )
            rls_tables = await conn.fetchval(
                "SELECT COUNT(*) FROM pg_tables "
                "WHERE schemaname = $1 AND tablename LIKE 'harness_%' AND rowsecurity",
                self.schema,
            )
        self.assertIn("lease_token", columns)
        self.assertEqual(policies, 15)
        self.assertEqual(rls_tables, 15)

    async def test_upgrade_removes_output_and_error_copies_from_legacy_events(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            old_migrations = Path(temporary)
            for source in sorted(MIGRATIONS_DIR.glob("*.sql"))[:20]:
                shutil.copyfile(source, old_migrations / source.name)
            await self.storage.apply_migrations(old_migrations)

        session = await self.storage.create_session(Session())
        run = await self.storage.create_run(RunState(
            session_id=session.session_id, status=RunStatus.COMPLETED,
            final_output="[EMAIL_1]",
        ))
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO harness_run_events (run_id, seq, event, step, data_json)
                VALUES ($1, 1, 'tool.completed', 1, $2::jsonb),
                       ($1, 2, 'run.completed', 2, $3::jsonb)
                """,
                run.run_id,
                '{"error":"sample@example.invalid","ok":false}',
                '{"output":"sample@example.invalid","usage":{"total_tokens":42}}',
            )
        self.assertFalse(await self.storage.healthcheck())
        self.assertEqual(await self.storage.apply_migrations(MIGRATIONS_DIR), [
            "021_redact_run_events.sql",
        ])
        events = await self.storage.list_run_events(run.run_id)
        self.assertEqual(events[0].data, {"ok": False})
        self.assertEqual(events[1].data, {"usage": {"total_tokens": 42}})
        self.assertEqual((await self.storage.get_run(run.run_id)).final_output, "[EMAIL_1]")
        self.assertTrue(await self.storage.healthcheck())

    async def test_changed_applied_migration_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "migrations"
            shutil.copytree(MIGRATIONS_DIR, target)
            first = await self.storage.apply_migrations(target)
            self.assertEqual(len(first), 21)
            (target / "018_agent_spec_catalog.sql").write_text(
                "SELECT 1;\n", encoding="utf-8"
            )
            with self.assertRaises(HarnessError) as raised:
                await self.storage.apply_migrations(target)
            self.assertEqual(
                raised.exception.code, "MIGRATION_CHECKSUM_MISMATCH"
            )


if __name__ == "__main__":
    unittest.main()
