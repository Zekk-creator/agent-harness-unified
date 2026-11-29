"""Helpers to provision a restricted PostgreSQL role for RLS enforcement."""

from __future__ import annotations

import re

import asyncpg


def _ident(value: str, name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", value):
        raise ValueError(f"invalid {name}: {value!r}")
    return value


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


async def setup_rls_role(
    admin_dsn: str,
    role: str,
    password: str,
    *,
    schema: str = "public",
) -> None:
    """Create/update a LOGIN role with DML grants and no BYPASSRLS.

    Run this with the owner/migration DSN. Then point the API at the app DSN:
    ``HARNESS_POSTGRES_APP_DSN=postgresql://role:password@host/db``.
    """
    role_name = _ident(role, "role")
    schema_name = _ident(schema, "schema")
    conn = await asyncpg.connect(admin_dsn)
    try:
        exists = await conn.fetchval(
            "SELECT 1 FROM pg_roles WHERE rolname = $1", role_name
        )
        if exists:
            await conn.execute(
                f'ALTER ROLE "{role_name}" WITH LOGIN PASSWORD {_literal(password)}'
            )
        else:
            await conn.execute(
                f'CREATE ROLE "{role_name}" WITH LOGIN PASSWORD {_literal(password)}'
            )
        database = await conn.fetchval("SELECT current_database()")
        db_name = _ident(str(database), "database")
        await conn.execute(
            f'GRANT CONNECT ON DATABASE "{db_name}" TO "{role_name}"'
        )
        await conn.execute(
            f'GRANT USAGE ON SCHEMA "{schema_name}" TO "{role_name}"'
        )
        await conn.execute(
            f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA '
            f'"{schema_name}" TO "{role_name}"'
        )
        # The DB-backed AgentSpec catalog is a global platform table without RLS.
        # The runtime only reads it; writes must go through the admin API/CLI with
        # a platform admin credential. Do not let a compromised app connection
        # rewrite prompts/tools for every tenant.
        catalog_table = await conn.fetchval(
            "SELECT to_regclass($1)",
            f'"{schema_name}".harness_agent_specs',
        )
        if catalog_table is not None:
            await conn.execute(
                f'REVOKE INSERT, UPDATE, DELETE ON TABLE '
                f'"{schema_name}".harness_agent_specs FROM "{role_name}"'
            )
        # Migration bookkeeping is owner-only; the app role must not be able to
        # rewrite migration history.
        migrations_table = await conn.fetchval(
            "SELECT to_regclass($1)",
            f'"{schema_name}".harness_schema_migrations',
        )
        if migrations_table is not None:
            await conn.execute(
                f'REVOKE ALL PRIVILEGES ON TABLE '
                f'"{schema_name}".harness_schema_migrations FROM "{role_name}"'
            )
        await conn.execute(
            f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA "{schema_name}" '
            f'TO "{role_name}"'
        )
        await conn.execute(
            f'ALTER DEFAULT PRIVILEGES IN SCHEMA "{schema_name}" GRANT '
            f'SELECT, INSERT, UPDATE, DELETE ON TABLES TO "{role_name}"'
        )
        await conn.execute(
            f'ALTER DEFAULT PRIVILEGES IN SCHEMA "{schema_name}" GRANT '
            f'USAGE, SELECT ON SEQUENCES TO "{role_name}"'
        )
    finally:
        await conn.close()
