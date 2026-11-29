"""Migration replay: every `harness migrate` re-applies all SQL files."""

from __future__ import annotations

import asyncio
import os
import unittest
import uuid
from pathlib import Path

import asyncpg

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

    async def test_migrations_can_be_replayed(self) -> None:
        first = await self.storage.apply_migrations(MIGRATIONS_DIR)
        second = await self.storage.apply_migrations(MIGRATIONS_DIR)
        self.assertEqual(first, second)
        self.assertIn("014_rls_tenant_isolation.sql", second)
        self.assertIn("015_run_lease_token.sql", second)
        self.assertIn("016_agent_spec_sessions.sql", second)
        self.assertIn("017_tenant_agent_allowlist.sql", second)
        self.assertIn("018_agent_spec_catalog.sql", second)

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
        self.assertEqual(policies, 14)
        self.assertEqual(rls_tables, 14)


if __name__ == "__main__":
    unittest.main()
