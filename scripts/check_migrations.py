"""Hard migration gate: apply every migration twice in a throwaway schema.

Usage:
    python scripts/check_migrations.py --dsn postgresql://...

`harness migrate` replays all SQL files on every deploy, so migrations must be
idempotent. This script fails (non-zero exit) if the second pass breaks.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import uuid
from pathlib import Path

import asyncpg

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5433/postgres"


async def check(dsn: str, migrations_dir: Path) -> None:
    files = sorted(migrations_dir.glob("*.sql"))
    if not files:
        raise RuntimeError(f"no migrations found in {migrations_dir}")

    schema = f"harness_mig_check_{uuid.uuid4().hex[:8]}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}"')
        for round_no in (1, 2):
            for migration in files:
                try:
                    await conn.execute(migration.read_text(encoding="utf-8"))
                except Exception as exc:
                    raise RuntimeError(
                        f"round {round_no} failed at {migration.name}: {exc}"
                    ) from exc

        columns = {
            row["column_name"]
            for row in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = 'harness_runs'",
                schema,
            )
        }
        if "lease_token" not in columns:
            raise RuntimeError("015_run_lease_token.sql did not add lease_token")
        session_columns = {
            row["column_name"]
            for row in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = 'harness_sessions'",
                schema,
            )
        }
        if "agent_spec" not in session_columns:
            raise RuntimeError("016_agent_spec_sessions.sql did not add agent_spec")
        catalog_table = await conn.fetchval(
            "SELECT to_regclass($1)", f"{schema}.harness_agent_specs"
        )
        if catalog_table is None:
            raise RuntimeError(
                "018_agent_spec_catalog.sql did not create harness_agent_specs"
            )
        policies = await conn.fetchval(
            "SELECT COUNT(*) FROM pg_policies WHERE schemaname = $1", schema
        )
        if policies != 14:
            raise RuntimeError(f"expected 14 RLS policies after replay, found {policies}")

        print(
            f"migrations replay OK: {len(files)} files x2, "
            f"lease_token/agent_spec present, {policies} RLS policies"
        )
    finally:
        try:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay migrations twice")
    parser.add_argument(
        "--dsn",
        default=os.getenv("HARNESS_TEST_PG_DSN", DEFAULT_DSN),
        help="PostgreSQL DSN (defaults to HARNESS_TEST_PG_DSN or localhost:5433)",
    )
    parser.add_argument(
        "--migrations-dir",
        default=str(Path(__file__).resolve().parents[1] / "migrations"),
        help="Directory containing SQL migrations",
    )
    args = parser.parse_args()
    asyncio.run(check(args.dsn, Path(args.migrations_dir)))


if __name__ == "__main__":
    main()
