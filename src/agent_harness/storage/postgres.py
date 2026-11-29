"""Production PostgreSQL StorageBackend powered by asyncpg."""

from __future__ import annotations

import hashlib
import json
import logging
from contextlib import asynccontextmanager, nullcontext
from datetime import date, datetime
from pathlib import Path
from typing import Any

from agent_harness.core.errors import (
    AgentSpecError,
    ApprovalExpiredError,
    ConcurrencyConflictError,
    ConflictError,
    HarnessError,
    NotFoundError,
    TenantQuotaExceededError,
)
from agent_harness.core.spec import AgentSpec, StoredAgentSpec
from agent_harness.core.tenant_context import current_tenant
from agent_harness.core.types import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
    Checkpoint,
    Message,
    RiskLevel,
    Role,
    RunEvent,
    RunState,
    RunStatus,
    Session,
    StreamEvent,
    TERMINAL_RUN_EVENTS,
    TERMINAL_RUN_STATUSES,
    ToolCall,
    ApiKey,
    IdempotencyRecord,
    TenantQuota,
    TenantAgentGrant,
    TenantUsage,
    ToolInvocation,
    TraceSpan,
    Usage,
    new_id,
    utc_now,
)
from agent_harness.storage.base import StorageBackend

logger = logging.getLogger("agent_harness.storage.postgres")


def _decode_jsonb(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str):
        return json.loads(value)
    return default


def _row_value(row: Any, key: str, default: Any = None) -> Any:
    """Read an optional column so old fake rows / pre-016 schemas keep working."""
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return default


class PostgresStorage(StorageBackend):
    """Async PostgreSQL persistence layer with pooling, JSONB state, and optimistic locking."""

    def __init__(
        self,
        dsn: str,
        *,
        min_pool_size: int = 2,
        max_pool_size: int = 10,
        command_timeout: float = 30.0,
        pool: Any | None = None,
        app_dsn: str | None = None,
        app_pool: Any | None = None,
    ) -> None:
        self.dsn = dsn
        self.app_dsn = app_dsn
        self.min_pool_size = min_pool_size
        self.max_pool_size = max_pool_size
        self.command_timeout = command_timeout
        self._pool = pool
        self._app_pool = app_pool
        self._owns_pool = pool is None
        self._owns_app_pool = app_pool is None

    async def initialize(self) -> None:
        if self._pool is not None:
            return
        try:
            import asyncpg  # type: ignore[import-not-found]
        except ImportError as exc:
            raise HarnessError(
                "asyncpg is required for PostgresStorage. Install with: pip install asyncpg",
                code="MISSING_DEPENDENCY",
            ) from exc

        self._pool = await asyncpg.create_pool(
            dsn=self.dsn,
            min_size=self.min_pool_size,
            max_size=self.max_pool_size,
            command_timeout=self.command_timeout,
        )
        if self.app_dsn:
            self._app_pool = await asyncpg.create_pool(
                dsn=self.app_dsn,
                min_size=self.min_pool_size,
                max_size=self.max_pool_size,
                command_timeout=self.command_timeout,
            )

    async def close(self) -> None:
        if (
            self._app_pool is not None
            and self._owns_app_pool
            and self._app_pool is not self._pool
        ):
            await self._app_pool.close()
            self._app_pool = None
        if self._pool is not None and self._owns_pool:
            await self._pool.close()
            self._pool = None

    def _require_pool(self) -> Any:
        if self._pool is None:
            raise HarnessError("PostgresStorage is not initialized. Call initialize() first.")
        return self._pool

    @asynccontextmanager
    async def _acquire(self):
        """Acquire an app-role connection and apply the current RLS tenant."""
        pool = self._app_pool or self._require_pool()
        tenant = current_tenant()
        async with pool.acquire() as conn:
            if self._app_pool is not None and tenant:
                await conn.execute(
                    "SELECT set_config('app.tenant_id', $1, false)", tenant
                )
            try:
                yield conn
            finally:
                if self._app_pool is not None and tenant:
                    try:
                        await conn.execute(
                            "SELECT set_config('app.tenant_id', '', false)"
                        )
                    except Exception:
                        pass

    @asynccontextmanager
    async def _admin_acquire(self):
        """Acquire an owner/bypass connection for cross-tenant maintenance."""
        async with self._require_pool().acquire() as conn:
            yield conn

    async def healthcheck(self) -> bool:
        async with self._admin_acquire() as conn:
            schema_exists = await conn.fetchval(
                """
                SELECT 1
                WHERE to_regclass('harness_schema_migrations') IS NOT NULL
                  AND to_regclass('harness_sessions') IS NOT NULL
                  AND to_regclass('harness_run_events') IS NOT NULL
                """
            )
            if not schema_exists:
                return False
            latest_migration = await conn.fetchval(
                "SELECT 1 FROM harness_schema_migrations WHERE filename = $1",
                "021_redact_run_events.sql",
            )
        if latest_migration != 1:
            return False
        if self._app_pool is not None:
            async with self._acquire() as conn:
                await conn.execute(
                    "SELECT 1 FROM harness_sessions, harness_runs, harness_run_events LIMIT 0"
                )
        return True

    async def apply_migrations(self, migrations_dir: str | Path) -> list[str]:
        """Apply only new .sql migrations, tracking filename + checksum.

        Re-running is safe and a no-op. If an already-applied migration file is
        edited, fail loudly instead of silently skipping or replaying a changed
        data migration; add a new migration file instead.
        """
        path = Path(migrations_dir)
        sql_files = sorted(path.glob("*.sql"))
        if not sql_files:
            raise HarnessError(
                f"No SQL migrations found in '{path}'", code="MIGRATIONS_NOT_FOUND"
            )
        applied: list[str] = []
        async with self._admin_acquire() as conn:
            async with conn.transaction():
                # Serialize concurrent migrate services.
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('harness_schema_migrations'))"
                )
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harness_schema_migrations (
                        filename   TEXT PRIMARY KEY,
                        checksum   TEXT NOT NULL,
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                    """
                )
                rows = await conn.fetch(
                    "SELECT filename, checksum FROM harness_schema_migrations"
                )
                existing = {row["filename"]: row["checksum"] for row in rows}
                for sql_file in sql_files:
                    sql = sql_file.read_text(encoding="utf-8")
                    checksum = hashlib.sha256(sql.encode("utf-8")).hexdigest()
                    previous = existing.get(sql_file.name)
                    if previous is not None:
                        if previous != checksum:
                            raise HarnessError(
                                f"Migration '{sql_file.name}' changed after it was applied; "
                                "add a new migration instead of editing an applied one",
                                code="MIGRATION_CHECKSUM_MISMATCH",
                            )
                        continue
                    await conn.execute(sql)
                    await conn.execute(
                        """
                        INSERT INTO harness_schema_migrations (filename, checksum)
                        VALUES ($1, $2)
                        """,
                        sql_file.name,
                        checksum,
                    )
                    applied.append(sql_file.name)
        return applied

    # --- Sessions ---
    async def create_session(self, session: Session) -> Session:
        async with self._acquire() as conn:
            await conn.execute(
                """
                INSERT INTO harness_sessions (
                    session_id, tenant_id, user_id, title, system_prompt,
                    allowed_tools, user_roles, pii_vault, metadata, created_at, updated_at,
                    agent_id, agent_version, agent_spec, agent_spec_hash
                )
                VALUES (
                    $1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb, $9::jsonb,
                    $10, $11, $12, $13, $14::jsonb, $15
                )
                """,
                session.session_id,
                session.tenant_id,
                session.user_id,
                session.title,
                session.system_prompt,
                json.dumps(session.allowed_tools, ensure_ascii=False),
                json.dumps(list(session.user_roles), ensure_ascii=False),
                json.dumps(session.pii_vault, ensure_ascii=False),
                json.dumps(session.metadata, ensure_ascii=False),
                session.created_at,
                session.updated_at,
                session.agent_id,
                session.agent_version,
                json.dumps(session.agent_spec, ensure_ascii=False),
                session.agent_spec_hash,
            )
        return session

    async def get_session_tenant(self, session_id: str) -> str | None:
        async with self._admin_acquire() as conn:
            return await conn.fetchval(
                "SELECT tenant_id FROM harness_sessions WHERE session_id = $1",
                session_id,
            )

    async def get_session(
        self, session_id: str, *, tenant_id: str | None = None
    ) -> Session | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT session_id, tenant_id, user_id, title, system_prompt,
                       allowed_tools, user_roles, pii_vault, metadata, created_at, updated_at,
                       agent_id, agent_version, agent_spec, agent_spec_hash
                FROM harness_sessions
                WHERE session_id = $1
                  AND ($2::text IS NULL OR tenant_id = $2)
                """,
                session_id,
                tenant_id,
            )
        return self._row_to_session(row) if row else None

    async def list_sessions(
        self, *, tenant_id: str | None = None, user_id: str | None = None, limit: int = 50
    ) -> list[Session]:
        conditions: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            params.append(tenant_id)
            conditions.append(f"tenant_id = ${len(params)}")
        if user_id is not None:
            params.append(user_id)
            conditions.append(f"user_id = ${len(params)}")
        params.append(limit)
        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"""
            SELECT session_id, tenant_id, user_id, title, system_prompt,
                   allowed_tools, user_roles, pii_vault, metadata, created_at, updated_at,
                   agent_id, agent_version, agent_spec, agent_spec_hash
            FROM harness_sessions
            {where_clause}
            ORDER BY updated_at DESC
            LIMIT ${len(params)}
        """
        async with self._acquire() as conn:
            rows = await conn.fetch(sql, *params)
        return [self._row_to_session(r) for r in rows]

    # --- Messages ---
    async def save_session_vault(self, session_id: str, vault: dict[str, Any]) -> None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE harness_sessions
                SET pii_vault = $2::jsonb, updated_at = $3
                WHERE session_id = $1
                RETURNING session_id
                """,
                session_id,
                json.dumps(vault, ensure_ascii=False),
                utc_now(),
            )
        if row is None:
            raise NotFoundError(f"Session '{session_id}' not found")

    async def save_session_metadata(self, session_id: str, metadata: dict[str, Any]) -> None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE harness_sessions
                SET metadata = $2::jsonb, updated_at = $3
                WHERE session_id = $1
                RETURNING session_id
                """,
                session_id,
                json.dumps(metadata, ensure_ascii=False),
                utc_now(),
            )
        if row is None:
            raise NotFoundError(f"Session '{session_id}' not found")

    async def create_api_key(self, api_key: ApiKey) -> ApiKey:
        async with self._admin_acquire() as conn:
            try:
                row = await conn.fetchrow(
                    """
                    INSERT INTO harness_api_keys (
                        key_id, tenant_id, name, key_hash, roles, active,
                        created_at, last_used_at, expires_at
                    )
                    VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9)
                    RETURNING *
                    """,
                    api_key.key_id,
                    api_key.tenant_id,
                    api_key.name,
                    api_key.key_hash,
                    json.dumps(list(api_key.roles)),
                    api_key.active,
                    api_key.created_at,
                    api_key.last_used_at,
                    api_key.expires_at,
                )
            except Exception as exc:
                import asyncpg

                if isinstance(exc, asyncpg.UniqueViolationError):
                    raise ConflictError(
                        "API key already exists", code="API_KEY_EXISTS"
                    ) from exc
                raise
        return self._row_to_api_key(row)

    async def get_api_key_by_hash(self, key_hash: str) -> ApiKey | None:
        async with self._admin_acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM harness_api_keys WHERE key_hash = $1", key_hash
            )
        return self._row_to_api_key(row) if row is not None else None

    async def list_api_keys(self, tenant_id: str | None = None) -> list[ApiKey]:
        async with self._admin_acquire() as conn:
            if tenant_id is None:
                rows = await conn.fetch(
                    "SELECT * FROM harness_api_keys ORDER BY created_at DESC"
                )
            else:
                rows = await conn.fetch(
                    "SELECT * FROM harness_api_keys WHERE tenant_id = $1 ORDER BY created_at DESC",
                    tenant_id,
                )
        return [self._row_to_api_key(row) for row in rows]

    async def revoke_api_key(self, key_id: str) -> None:
        async with self._admin_acquire() as conn:
            updated = await conn.fetchval(
                "UPDATE harness_api_keys SET active = FALSE WHERE key_id = $1 RETURNING key_id",
                key_id,
            )
        if updated is None:
            raise NotFoundError(f"API key '{key_id}' not found")

    async def touch_api_key(self, key_id: str) -> None:
        async with self._admin_acquire() as conn:
            await conn.execute(
                "UPDATE harness_api_keys SET last_used_at = NOW() WHERE key_id = $1",
                key_id,
            )

    async def begin_tool_invocation(
        self, invocation: ToolInvocation
    ) -> ToolInvocation | None:
        async with self._acquire() as conn:
            inserted = await conn.fetchrow(
                """
                INSERT INTO harness_tool_invocations (
                    invocation_id, run_id, session_id, tool_call_id, tool_name,
                    idempotency_key, status, output, created_at, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (run_id, tool_call_id) DO NOTHING
                RETURNING invocation_id
                """,
                invocation.invocation_id,
                invocation.run_id,
                invocation.session_id,
                invocation.tool_call_id,
                invocation.tool_name,
                invocation.idempotency_key,
                invocation.status,
                invocation.output,
                invocation.created_at,
                invocation.updated_at,
            )
            if inserted is not None:
                return None
            row = await conn.fetchrow(
                """
                SELECT * FROM harness_tool_invocations
                WHERE run_id = $1 AND tool_call_id = $2
                """,
                invocation.run_id,
                invocation.tool_call_id,
            )
        return self._row_to_invocation(row) if row is not None else None

    async def finish_tool_invocation(
        self, run_id: str, tool_call_id: str, status: str, output: str | None
    ) -> None:
        async with self._acquire() as conn:
            updated = await conn.fetchval(
                """
                UPDATE harness_tool_invocations
                SET status = $3, output = $4, updated_at = $5
                WHERE run_id = $1 AND tool_call_id = $2
                RETURNING invocation_id
                """,
                run_id,
                tool_call_id,
                status,
                output,
                utc_now(),
            )
        if updated is None:
            raise NotFoundError(f"Tool invocation '{run_id}/{tool_call_id}' not found")

    async def get_tool_invocation(
        self, run_id: str, tool_call_id: str
    ) -> ToolInvocation | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM harness_tool_invocations
                WHERE run_id = $1 AND tool_call_id = $2
                """,
                run_id,
                tool_call_id,
            )
        return self._row_to_invocation(row) if row is not None else None

    async def save_artifact(self, session_id: str, run_id: str, content: str) -> str:
        artifact_id = new_id("art")
        async with self._acquire() as conn:
            await conn.execute(
                """
                INSERT INTO harness_artifacts (artifact_id, session_id, run_id, content)
                VALUES ($1, $2, $3, $4)
                """,
                artifact_id,
                session_id,
                run_id,
                content,
            )
        return artifact_id

    async def read_artifact(
        self,
        artifact_id: str,
        session_id: str,
        offset: int,
        limit: int,
        *,
        tenant_id: str | None = None,
    ) -> tuple[str, int] | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT a.content
                FROM harness_artifacts a
                JOIN harness_sessions s ON s.session_id = a.session_id
                WHERE a.artifact_id = $1
                  AND a.session_id = $2
                  AND ($3::text IS NULL OR s.tenant_id = $3)
                """,
                artifact_id,
                session_id,
                tenant_id,
            )
        if row is None:
            return None
        content = row["content"]
        total = len(content)
        safe_offset = max(0, min(offset, total))
        safe_limit = max(1, limit)
        return content[safe_offset : safe_offset + safe_limit], total

    async def append_message(
        self, session_id: str, message: Message, *, run_id: str | None = None
    ) -> None:
        async with self._acquire() as conn:
            async with conn.transaction():
                # 同一会话的并发 append 串行化，避免 MAX(seq_no)+1 竞争
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    session_id,
                )
                next_seq = await conn.fetchval(
                    "SELECT COALESCE(MAX(seq_no), 0) + 1 FROM harness_messages WHERE session_id = $1",
                    session_id,
                )
                await conn.execute(
                    """
                    INSERT INTO harness_messages (
                        message_id, session_id, run_id, seq_no, role, content,
                        name, tool_call_id, tool_calls_json, pinned, metadata, created_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, $11::jsonb, $12)
                    """,
                    message.message_id,
                    session_id,
                    run_id,
                    int(next_seq),
                    message.role.value,
                    message.content,
                    message.name,
                    message.tool_call_id,
                    json.dumps([tc.to_dict() for tc in message.tool_calls], ensure_ascii=False),
                    message.pinned,
                    json.dumps(message.metadata, ensure_ascii=False),
                    message.created_at,
                )
                await conn.execute(
                    "UPDATE harness_sessions SET updated_at = $2 WHERE session_id = $1",
                    session_id,
                    utc_now(),
                )

    async def list_messages(self, session_id: str) -> list[Message]:
        async with self._acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT message_id, run_id, role, content, name, tool_call_id,
                       tool_calls_json, pinned, metadata, created_at, seq_no
                FROM harness_messages
                WHERE session_id = $1
                ORDER BY seq_no ASC
                """,
                session_id,
            )
        return [self._row_to_message(r) for r in rows]

    async def get_run_input_message(self, session_id: str, run_id: str) -> Message | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT message_id, run_id, role, content, name, tool_call_id,
                       tool_calls_json, pinned, metadata, created_at, seq_no
                FROM harness_messages
                WHERE session_id = $1 AND run_id = $2 AND role = 'user'
                ORDER BY seq_no ASC
                LIMIT 1
                """,
                session_id,
                run_id,
            )
        return self._row_to_message(row) if row is not None else None

    async def list_run_context_messages(self, session_id: str, run_id: str) -> list[Message]:
        """History as of the run's input, plus everything this run produced.

        This keeps retries deterministic: a reclaimed run does not inherit partial
        output from other runs that started after its input message.
        """
        async with self._acquire() as conn:
            rows = await conn.fetch(
                """
                WITH input AS (
                    SELECT seq_no
                    FROM harness_messages
                    WHERE session_id = $1 AND run_id = $2 AND role = 'user'
                    ORDER BY seq_no ASC
                    LIMIT 1
                )
                SELECT m.message_id, m.run_id, m.role, m.content, m.name,
                       m.tool_call_id, m.tool_calls_json, m.pinned, m.metadata,
                       m.created_at, m.seq_no
                FROM harness_messages m
                WHERE m.session_id = $1
                  AND (
                      NOT EXISTS (SELECT 1 FROM input)
                      OR m.run_id = $2
                      OR m.seq_no <= (SELECT seq_no FROM input)
                  )
                ORDER BY m.seq_no ASC
                """,
                session_id,
                run_id,
            )
        return [self._row_to_message(r) for r in rows]

    async def list_messages_page(
        self,
        session_id: str,
        limit: int,
        before_seq: int | None = None,
        *,
        tenant_id: str | None = None,
    ) -> tuple[list[Message], bool]:
        async with self._acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT m.message_id, m.run_id, m.role, m.content, m.name, m.tool_call_id,
                       m.tool_calls_json, m.pinned, m.metadata, m.created_at, m.seq_no
                FROM harness_messages m
                JOIN harness_sessions s ON s.session_id = m.session_id
                WHERE m.session_id = $1
                  AND ($2::bigint IS NULL OR m.seq_no < $2)
                  AND ($4::text IS NULL OR s.tenant_id = $4)
                ORDER BY m.seq_no DESC
                LIMIT $3
                """,
                session_id,
                before_seq,
                limit + 1,
                tenant_id,
            )
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        return [self._row_to_message(row) for row in reversed(page_rows)], has_more

    async def list_sessions_with_vault(
        self, limit: int, after_session_id: str | None = None
    ) -> list[Session]:
        async with self._admin_acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT *
                FROM harness_sessions
                WHERE pii_vault <> '{}'::jsonb
                  AND ($2::text IS NULL OR session_id > $2)
                ORDER BY session_id ASC
                LIMIT $1
                """,
                limit,
                after_session_id,
            )
        return [self._row_to_session(row) for row in rows]

    async def update_session_vault_if(
        self, session_id: str, expected: dict[str, Any], new_vault: dict[str, Any]
    ) -> bool:
        async with self._acquire() as conn:
            updated = await conn.fetchval(
                """
                UPDATE harness_sessions
                SET pii_vault = $3::jsonb, updated_at = NOW()
                WHERE session_id = $1 AND pii_vault = $2::jsonb
                RETURNING session_id
                """,
                session_id,
                json.dumps(expected, ensure_ascii=False),
                json.dumps(new_vault, ensure_ascii=False),
            )
        return updated is not None

    async def delete_session(
        self, session_id: str, *, tenant_id: str | None = None
    ) -> bool:
        async with self._acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))", session_id
                )
                active = await conn.fetchval(
                    """
                    SELECT 1 FROM harness_runs
                    WHERE session_id = $1
                      AND status IN ('pending', 'running', 'waiting_approval')
                    LIMIT 1
                    FOR UPDATE
                    """,
                    session_id,
                )
                if active is not None:
                    raise ConcurrencyConflictError(
                        f"Session '{session_id}' still has active runs",
                        code="SESSION_BUSY",
                    )
                await conn.execute(
                    """
                    DELETE FROM harness_idempotency_keys
                    WHERE run_id IN (
                        SELECT r.run_id
                        FROM harness_runs r
                        JOIN harness_sessions s ON s.session_id = r.session_id
                        WHERE r.session_id = $1
                          AND ($2::text IS NULL OR s.tenant_id = $2)
                    )
                    """,
                    session_id,
                    tenant_id,
                )
                deleted = await conn.fetchval(
                    """
                    DELETE FROM harness_sessions
                    WHERE session_id = $1
                      AND ($2::text IS NULL OR tenant_id = $2)
                    RETURNING session_id
                    """,
                    session_id,
                    tenant_id,
                )
        return deleted is not None

    async def count_sessions_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._admin_acquire() as conn:
            count = await conn.fetchval(
                """
                SELECT COUNT(*)
                FROM harness_sessions s
                WHERE s.updated_at < $1
                  AND ($2::text IS NULL OR s.tenant_id = $2)
                  AND NOT EXISTS (
                      SELECT 1 FROM harness_runs r
                      WHERE r.session_id = s.session_id
                        AND r.status IN ('pending', 'running', 'waiting_approval')
                  )
                """,
                cutoff,
                tenant_id,
            )
        return int(count)

    async def purge_sessions_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._admin_acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    SELECT s.session_id
                    FROM harness_sessions s
                    WHERE s.updated_at < $1
                      AND ($2::text IS NULL OR s.tenant_id = $2)
                      AND NOT EXISTS (
                          SELECT 1 FROM harness_runs r
                          WHERE r.session_id = s.session_id
                            AND r.status IN ('pending', 'running', 'waiting_approval')
                      )
                    FOR UPDATE
                    """,
                    cutoff,
                    tenant_id,
                )
                session_ids = [row["session_id"] for row in rows]
                if not session_ids:
                    return 0
                await conn.execute(
                    """
                    DELETE FROM harness_idempotency_keys
                    WHERE run_id IN (
                        SELECT run_id FROM harness_runs
                        WHERE session_id = ANY($1::text[])
                    )
                    """,
                    session_ids,
                )
                await conn.execute(
                    "DELETE FROM harness_sessions WHERE session_id = ANY($1::text[])",
                    session_ids,
                )
        return len(session_ids)

    async def purge_idempotency_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._admin_acquire() as conn:
            count = await conn.fetchval(
                """
                WITH deleted AS (
                    DELETE FROM harness_idempotency_keys
                    WHERE created_at < $1
                      AND ($2::text IS NULL OR tenant_id = $2)
                    RETURNING 1
                )
                SELECT COUNT(*) FROM deleted
                """,
                cutoff,
                tenant_id,
            )
        return int(count)

    async def purge_rate_limit_windows_before(
        self, cutoff: datetime, tenant_id: str | None = None
    ) -> int:
        async with self._admin_acquire() as conn:
            count = await conn.fetchval(
                """
                WITH deleted AS (
                    DELETE FROM harness_rate_limit_windows
                    WHERE window_start < $1
                      AND ($2::text IS NULL OR tenant_id = $2)
                    RETURNING 1
                )
                SELECT COUNT(*) FROM deleted
                """,
                cutoff,
                tenant_id,
            )
        return int(count)

    # --- Runs & Checkpoints ---
    @staticmethod
    def _encode_run_meta(run: RunState) -> dict[str, Any]:
        run_meta = {
            **run.metadata,
            "_pending_tool_calls": [tc.to_dict() for tc in run.pending_tool_calls],
            "_pending_approval_id": run.pending_approval_id,
        }
        if run.budget:
            run_meta["_budget"] = dict(run.budget)
        if run.temperature is not None:
            run_meta["_temperature"] = run.temperature
        if run.tool_roles is not None:
            run_meta["_tool_roles"] = list(run.tool_roles)
        if run.requester_subject:
            run_meta["_requester_subject"] = run.requester_subject
        if run.execution_deadline_at is not None:
            run_meta["_harness_deadline_at"] = run.execution_deadline_at
        if run.execution_time_remaining is not None:
            run_meta["_harness_time_remaining"] = run.execution_time_remaining
        if run.resume_in_worker:
            run_meta["_harness_resume_in_worker"] = True
        if run.execution_token:
            run_meta["_execution_token"] = run.execution_token
            if run.execution_started_at is not None:
                run_meta["_execution_started_at"] = run.execution_started_at.isoformat()
        return run_meta

    async def create_run(
        self, run: RunState, *, single_active: bool = False
    ) -> RunState:
        run_meta = self._encode_run_meta(run)
        async with self._acquire() as conn:
            if single_active:
                # Serialize the check+insert per session. Without the advisory
                # lock two concurrent requests could both observe "no active run"
                # and race two runs onto the same session-level PII vault.
                async with conn.transaction():
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtext($1))",
                        run.session_id,
                    )
                    active = await conn.fetchval(
                        """
                        SELECT 1
                        FROM harness_runs
                        WHERE session_id = $1
                          AND status IN ('pending', 'running', 'waiting_approval')
                        LIMIT 1
                        """,
                        run.session_id,
                    )
                    if active is not None:
                        raise ConcurrencyConflictError(
                            f"Session '{run.session_id}' already has an active run",
                            code="SESSION_BUSY",
                        )
                    await self._insert_run(conn, run, run_meta)
            else:
                await self._insert_run(conn, run, run_meta)
        return run

    async def create_run_with_input(
        self,
        run: RunState,
        message: Message,
        vault: dict[str, Any] | None,
        *,
        single_active: bool = False,
        tenant_concurrency_limit: int = 0,
    ) -> RunState:
        """Insert run + first user message (+ vault) atomically.

        A worker must never observe a PENDING run whose input message (or PII
        vault) has not been committed yet. The tenant concurrency cap is
        enforced in this same transaction so two concurrent submissions cannot
        both observe a free slot.
        """
        run_meta = self._encode_run_meta(run)
        async with self._acquire() as conn:
            async with conn.transaction():
                if tenant_concurrency_limit > 0:
                    await self._admit_tenant_run(
                        conn, run.session_id, tenant_concurrency_limit
                    )
                if single_active:
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtext($1))",
                        run.session_id,
                    )
                    active = await conn.fetchval(
                        """
                        SELECT 1
                        FROM harness_runs
                        WHERE session_id = $1
                          AND status IN ('pending', 'running', 'waiting_approval')
                        LIMIT 1
                        """,
                        run.session_id,
                    )
                    if active is not None:
                        raise ConcurrencyConflictError(
                            f"Session '{run.session_id}' already has an active run",
                            code="SESSION_BUSY",
                        )
                await self._insert_run(conn, run, run_meta)
                # Same advisory lock used by append_message; reentrant inside
                # this transaction and keeps seq_no allocation serialized.
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    run.session_id,
                )
                next_seq = await conn.fetchval(
                    "SELECT COALESCE(MAX(seq_no), 0) + 1 FROM harness_messages "
                    "WHERE session_id = $1",
                    run.session_id,
                )
                await conn.execute(
                    """
                    INSERT INTO harness_messages (
                        message_id, session_id, run_id, seq_no, role, content,
                        name, tool_call_id, tool_calls_json, pinned, metadata, created_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, $11::jsonb, $12)
                    """,
                    message.message_id,
                    run.session_id,
                    run.run_id,
                    int(next_seq),
                    message.role.value,
                    message.content,
                    message.name,
                    message.tool_call_id,
                    json.dumps(
                        [tc.to_dict() for tc in message.tool_calls],
                        ensure_ascii=False,
                    ),
                    message.pinned,
                    json.dumps(message.metadata, ensure_ascii=False),
                    message.created_at,
                )
                if vault is not None:
                    await conn.execute(
                        """
                        UPDATE harness_sessions
                        SET pii_vault = $2::jsonb, updated_at = $3
                        WHERE session_id = $1
                        """,
                        run.session_id,
                        json.dumps(vault, ensure_ascii=False),
                        utc_now(),
                    )
                else:
                    await conn.execute(
                        "UPDATE harness_sessions SET updated_at = $2 WHERE session_id = $1",
                        run.session_id,
                        utc_now(),
                    )
        return run

    async def _admit_tenant_run(
        self, conn: Any, session_id: str, limit: int
    ) -> None:
        """Reject a new run when its tenant is at the concurrency cap.

        Must run inside the caller's transaction. The tenant-scoped advisory
        lock serializes admission for that tenant until commit, so a concurrent
        submission on another session waits and then counts the committed run
        instead of the stale pre-lock value. It is acquired before the
        per-session lock used below; keep that order in future callers to avoid
        deadlocks. The lock lives in the two-key advisory space, separate from
        the single-key session locks.
        """
        tenant_id = await conn.fetchval(
            "SELECT tenant_id FROM harness_sessions WHERE session_id = $1",
            session_id,
        )
        if tenant_id is None:
            # Missing session (or a row hidden by RLS): the insert below fails
            # on the session foreign key, preserving the previous behavior.
            return
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext('harness.tenant_quota'), hashtext($1))",
            tenant_id,
        )
        active = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM harness_runs r
            JOIN harness_sessions s ON s.session_id = r.session_id
            WHERE s.tenant_id = $1
              AND r.status IN ('pending', 'running', 'waiting_approval')
            """,
            tenant_id,
        )
        if int(active) >= limit:
            raise TenantQuotaExceededError(
                "tenant concurrent run quota exceeded",
                code="TENANT_CONCURRENCY_EXCEEDED",
                details={"limit": limit, "active": int(active)},
            )

    async def _insert_run(self, conn: Any, run: RunState, run_meta: dict[str, Any]) -> None:
        await conn.execute(
            """
            INSERT INTO harness_runs (
                run_id, session_id, status, model, current_step, version,
                input_text, final_output, error_code, error_message,
                usage_json, metadata, started_at, updated_at, completed_at,
                cancel_requested, cancelled_at, lease_owner, lease_expires_at, attempts
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12::jsonb, $13, $14, $15, $16, $17, $18, $19, $20)
            """,
            run.run_id,
            run.session_id,
            run.status.value,
            run.model,
            run.current_step,
            run.version,
            run.input_text,
            run.final_output,
            run.error_code,
            run.error_message,
            json.dumps(run.usage.to_dict(), ensure_ascii=False),
            json.dumps(run_meta, ensure_ascii=False),
            run.started_at,
            run.updated_at,
            run.completed_at,
            run.cancel_requested,
            run.cancelled_at,
            run.lease_owner,
            run.lease_expires_at,
            run.attempts,
        )

    async def update_run(self, run: RunState, *, expected_version: int | None = None) -> RunState:
        now = utc_now()
        run_meta = self._encode_run_meta(run)
        terminal = run.status in TERMINAL_RUN_STATUSES
        async with self._acquire() as conn, (conn.transaction() if terminal else nullcontext()):
            # Lease ownership is mutated only by claim/heartbeat/release. Writes
            # carry the caller's fencing token and are rejected after a reclaim.
            row = await conn.fetchrow(
                """
                UPDATE harness_runs
                SET status = $2,
                    model = $3,
                    current_step = $4,
                    version = version + 1,
                    final_output = $5,
                    error_code = $6,
                    error_message = $7,
                    usage_json = $8::jsonb,
                    metadata = $9::jsonb,
                    updated_at = $10,
                    completed_at = $11,
                    cancel_requested = cancel_requested OR $12,
                    cancelled_at = COALESCE(cancelled_at, $13)
                WHERE run_id = $1
                  AND ($14::int IS NULL OR version = $14)
                  AND ($15::text IS NULL OR lease_token = $15)
                  AND (status NOT IN ('completed', 'failed', 'cancelled') OR status = $2)
                RETURNING version
                """,
                run.run_id,
                run.status.value,
                run.model,
                run.current_step,
                run.final_output,
                run.error_code,
                run.error_message,
                json.dumps(run.usage.to_dict(), ensure_ascii=False),
                json.dumps(run_meta, ensure_ascii=False),
                now,
                run.completed_at,
                run.cancel_requested,
                run.cancelled_at,
                expected_version,
                run.lease_token,
            )
            if row is None:
                if run.lease_token is not None:
                    raise ConcurrencyConflictError(
                        f"Worker lease for run '{run.run_id}' is no longer valid"
                    )
                if expected_version is not None:
                    raise ConcurrencyConflictError(
                        f"Optimistic lock failed for run '{run.run_id}' at expected version {expected_version}"
                    )
                raise NotFoundError(f"Run '{run.run_id}' not found")
            if terminal:
                await self._append_run_event(conn, run.terminal_event())
            run.version = int(row["version"])
        run.updated_at = now
        return run

    async def renew_execution_lock(self, run_id: str, token: str) -> bool:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE harness_runs
                SET metadata = jsonb_set(
                        metadata,
                        '{_execution_started_at}',
                        to_jsonb($3::text),
                        true
                    ),
                    updated_at = NOW()
                WHERE run_id = $1
                  AND metadata->>'_execution_token' = $2
                  AND status IN ('waiting_approval', 'running')
                RETURNING run_id
                """,
                run_id,
                token,
                utc_now().isoformat(),
            )
        return row is not None

    async def touch_run(self, run_id: str) -> bool:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE harness_runs
                SET updated_at = NOW()
                WHERE run_id = $1 AND status = 'running'
                RETURNING run_id
                """,
                run_id,
            )
        return row is not None

    async def get_run(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> RunState | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT r.run_id, r.session_id, r.status, r.model, r.current_step,
                       r.version, r.input_text, r.final_output, r.error_code,
                       r.error_message, r.usage_json, r.metadata, r.started_at,
                       r.updated_at, r.completed_at, r.cancel_requested,
                       r.cancelled_at, r.lease_owner, r.lease_expires_at,
                       r.lease_token, r.attempts
                FROM harness_runs r
                JOIN harness_sessions s ON s.session_id = r.session_id
                WHERE r.run_id = $1
                  AND ($2::text IS NULL OR s.tenant_id = $2)
                """,
                run_id,
                tenant_id,
            )
        return self._row_to_run(row) if row else None

    async def get_idempotency_record(
        self, tenant_id: str, scope: str, idempotency_key: str
    ) -> IdempotencyRecord | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM harness_idempotency_keys
                WHERE tenant_id = $1 AND scope = $2 AND idempotency_key = $3
                """,
                tenant_id,
                scope,
                idempotency_key,
            )
        return self._row_to_idempotency(row) if row is not None else None

    async def create_idempotency_record(self, record: IdempotencyRecord) -> bool:
        async with self._acquire() as conn:
            inserted = await conn.fetchval(
                """
                INSERT INTO harness_idempotency_keys (
                    tenant_id, scope, idempotency_key, request_hash, run_id, created_at
                )
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (tenant_id, scope, idempotency_key) DO NOTHING
                RETURNING idempotency_key
                """,
                record.tenant_id,
                record.scope,
                record.idempotency_key,
                record.request_hash,
                record.run_id,
                record.created_at,
            )
        return inserted is not None

    async def delete_idempotency_record(
        self, tenant_id: str, scope: str, idempotency_key: str, *,
        expected_run_id: str | None = None,
    ) -> None:
        async with self._acquire() as conn:
            await conn.execute(
                """
                DELETE FROM harness_idempotency_keys
                WHERE tenant_id = $1 AND scope = $2 AND idempotency_key = $3
                  AND ($4::text IS NULL OR run_id = $4)
                """,
                tenant_id,
                scope,
                idempotency_key,
                expected_run_id,
            )

    async def get_tenant_quota(self, tenant_id: str) -> TenantQuota | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM harness_tenant_quotas WHERE tenant_id = $1", tenant_id
            )
        return self._row_to_tenant_quota(row) if row is not None else None

    async def set_tenant_quota(self, quota: TenantQuota) -> TenantQuota:
        async with self._admin_acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO harness_tenant_quotas (
                    tenant_id, max_concurrent_runs, max_requests_per_minute,
                    max_tokens_per_day, updated_at
                )
                VALUES ($1, $2, $3, $4, NOW())
                ON CONFLICT (tenant_id) DO UPDATE
                SET max_concurrent_runs = EXCLUDED.max_concurrent_runs,
                    max_requests_per_minute = EXCLUDED.max_requests_per_minute,
                    max_tokens_per_day = EXCLUDED.max_tokens_per_day,
                    updated_at = NOW()
                RETURNING *
                """,
                quota.tenant_id,
                quota.max_concurrent_runs,
                quota.max_requests_per_minute,
                quota.max_tokens_per_day,
            )
        return self._row_to_tenant_quota(row)

    async def list_tenant_quotas(self) -> list[TenantQuota]:
        async with self._admin_acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM harness_tenant_quotas ORDER BY tenant_id"
            )
        return [self._row_to_tenant_quota(row) for row in rows]

    async def list_tenant_agent_grants(self, tenant_id: str) -> list[TenantAgentGrant]:
        async with self._acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT tenant_id, agent_id, versions, enabled, created_at, updated_at
                FROM harness_tenant_agents
                WHERE tenant_id = $1
                ORDER BY agent_id
                """,
                tenant_id,
            )
        return [self._row_to_tenant_agent_grant(row) for row in rows]

    async def upsert_tenant_agent_grant(
        self, grant: TenantAgentGrant
    ) -> TenantAgentGrant:
        async with self._admin_acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO harness_tenant_agents (
                    tenant_id, agent_id, versions, enabled, created_at, updated_at
                )
                VALUES ($1, $2, $3::jsonb, $4, $5, $6)
                ON CONFLICT (tenant_id, agent_id) DO UPDATE
                SET versions = EXCLUDED.versions,
                    enabled = EXCLUDED.enabled,
                    updated_at = EXCLUDED.updated_at
                RETURNING tenant_id, agent_id, versions, enabled, created_at, updated_at
                """,
                grant.tenant_id,
                grant.agent_id,
                json.dumps(list(grant.versions), ensure_ascii=False),
                grant.enabled,
                grant.created_at,
                grant.updated_at,
            )
        return self._row_to_tenant_agent_grant(row)

    async def delete_tenant_agent_grants(
        self, tenant_id: str, agent_id: str | None = None
    ) -> int:
        async with self._admin_acquire() as conn:
            rows = await conn.fetch(
                """
                DELETE FROM harness_tenant_agents
                WHERE tenant_id = $1
                  AND ($2::text IS NULL OR agent_id = $2)
                RETURNING agent_id
                """,
                tenant_id,
                agent_id,
            )
        return len(rows)

    async def list_agent_specs(
        self, include_disabled: bool = False
    ) -> list[StoredAgentSpec]:
        status_clause = "" if include_disabled else "WHERE status = 'active'"
        async with self._acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT agent_id, version, spec, status, created_at, updated_at, created_by
                FROM harness_agent_specs
                {status_clause}
                ORDER BY created_at, agent_id, version
                """
            )
        records: list[StoredAgentSpec] = []
        for row in rows:
            try:
                records.append(self._row_to_agent_spec(row))
            except AgentSpecError:
                logger.exception(
                    "skipping invalid DB AgentSpec %s@%s",
                    row["agent_id"],
                    row["version"],
                )
        return records

    async def create_agent_spec(self, record: StoredAgentSpec) -> StoredAgentSpec:
        async with self._admin_acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO harness_agent_specs (
                    agent_id, version, spec, status, created_at, updated_at, created_by
                )
                VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7)
                ON CONFLICT (agent_id, version) DO NOTHING
                RETURNING agent_id, version, spec, status, created_at, updated_at, created_by
                """,
                record.spec.agent_id,
                record.spec.version,
                json.dumps(record.spec.to_dict(), ensure_ascii=False),
                record.status,
                record.created_at,
                record.updated_at,
                record.created_by,
            )
        if row is None:
            raise ConflictError(
                f"AgentSpec '{record.spec.agent_id}@{record.spec.version}' already exists"
            )
        return self._row_to_agent_spec(row)

    async def set_agent_spec_status(
        self, agent_id: str, version: str, status: str
    ) -> StoredAgentSpec | None:
        async with self._admin_acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE harness_agent_specs
                SET status = $3, updated_at = NOW()
                WHERE agent_id = $1 AND version = $2
                RETURNING agent_id, version, spec, status, created_at, updated_at, created_by
                """,
                agent_id,
                version,
                status,
            )
        return self._row_to_agent_spec(row) if row is not None else None

    async def increment_rate_limit(
        self, tenant_id: str, window_start: datetime
    ) -> int:
        async with self._acquire() as conn:
            count = await conn.fetchval(
                """
                INSERT INTO harness_rate_limit_windows (tenant_id, window_start, count)
                VALUES ($1, $2, 1)
                ON CONFLICT (tenant_id, window_start)
                DO UPDATE SET count = harness_rate_limit_windows.count + 1
                RETURNING count
                """,
                tenant_id,
                window_start,
            )
        return int(count)

    async def count_active_runs(self, tenant_id: str) -> int:
        async with self._acquire() as conn:
            count = await conn.fetchval(
                """
                SELECT COUNT(*)
                FROM harness_runs r
                JOIN harness_sessions s ON s.session_id = r.session_id
                WHERE s.tenant_id = $1
                  AND r.status IN ('pending', 'running', 'waiting_approval')
                """,
                tenant_id,
            )
        return int(count)

    async def get_tenant_usage(
        self, tenant_id: str, usage_date: date
    ) -> TenantUsage:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT * FROM harness_tenant_usage
                WHERE tenant_id = $1 AND usage_date = $2
                """,
                tenant_id,
                usage_date,
            )
        if row is None:
            return TenantUsage(tenant_id=tenant_id, usage_date=usage_date)
        return self._row_to_tenant_usage(row)

    async def add_tenant_usage(
        self,
        tenant_id: str,
        usage_date: date,
        *,
        runs_delta: int = 1,
        tokens_delta: int = 0,
    ) -> TenantUsage:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO harness_tenant_usage (
                    tenant_id, usage_date, runs_count, tokens_used, updated_at
                )
                VALUES ($1, $2, $3, $4, NOW())
                ON CONFLICT (tenant_id, usage_date) DO UPDATE
                SET runs_count = harness_tenant_usage.runs_count + EXCLUDED.runs_count,
                    tokens_used = harness_tenant_usage.tokens_used + EXCLUDED.tokens_used,
                    updated_at = NOW()
                RETURNING *
                """,
                tenant_id,
                usage_date,
                runs_delta,
                tokens_delta,
            )
        return self._row_to_tenant_usage(row)

    async def claim_pending_run(
        self, worker_id: str, lease_seconds: int
    ) -> RunState | None:
        lease_token = new_id("lease")
        async with self._admin_acquire() as conn:
            row = await conn.fetchrow(
                """
                WITH candidate AS (
                    SELECT run_id
                    FROM harness_runs
                    WHERE status = 'pending'
                       OR (
                           status = 'running'
                           AND lease_expires_at IS NOT NULL
                           AND lease_expires_at < NOW()
                       )
                       OR (
                           status = 'waiting_approval'
                           AND metadata->>'_harness_resume_in_worker' = 'true'
                           AND (lease_expires_at IS NULL OR lease_expires_at < NOW())
                       )
                    ORDER BY started_at ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE harness_runs r
                SET status = CASE WHEN r.status = 'pending' THEN 'running' ELSE r.status END,
                    lease_owner = $1,
                    lease_token = $3,
                    lease_expires_at = NOW() + ($2 * INTERVAL '1 second'),
                    version = r.version + 1,
                    attempts = r.attempts + 1,
                    updated_at = NOW()
                FROM candidate c
                WHERE r.run_id = c.run_id
                RETURNING r.*
                """,
                worker_id,
                lease_seconds,
                lease_token,
            )
        return self._row_to_run(row) if row is not None else None

    async def renew_run_lease(
        self, run_id: str, worker_id: str, lease_token: str, lease_seconds: int
    ) -> bool:
        async with self._acquire() as conn:
            updated = await conn.fetchval(
                """
                UPDATE harness_runs
                SET lease_expires_at = NOW() + ($4 * INTERVAL '1 second'),
                    updated_at = NOW()
                WHERE run_id = $1
                  AND lease_owner = $2
                  AND lease_token = $3
                  AND status IN ('running', 'waiting_approval')
                RETURNING run_id
                """,
                run_id,
                worker_id,
                lease_token,
                lease_seconds,
            )
        return updated is not None

    async def release_run_lease(
        self, run_id: str, worker_id: str, lease_token: str
    ) -> None:
        async with self._acquire() as conn:
            await conn.execute(
                """
                UPDATE harness_runs
                SET lease_owner = NULL,
                    lease_token = NULL,
                    lease_expires_at = NULL,
                    updated_at = NOW()
                WHERE run_id = $1
                  AND lease_owner = $2
                  AND lease_token = $3
                """,
                run_id,
                worker_id,
                lease_token,
            )

    async def fail_stale_runs(self, cutoff: datetime, limit: int = 1000) -> int:
        """Fail RUNNING runs that have no lease and have not updated for a while.

        Sync/SSE runs are not worker-leased. If the serving process crashes or a
        client disconnects before cleanup, such rows would otherwise stay RUNNING
        forever and keep consuming tenant concurrency quota.
        """
        async with self._admin_acquire() as conn:
            rows = await conn.fetch(
                """
                WITH stale AS (
                    SELECT run_id
                    FROM harness_runs
                    WHERE (
                        status = 'running'
                        AND lease_owner IS NULL
                        AND lease_expires_at IS NULL
                        AND updated_at < $1
                    ) OR (
                        status = 'pending'
                        AND updated_at < $1
                        AND NOT EXISTS (
                            SELECT 1 FROM harness_messages m
                            WHERE m.run_id = harness_runs.run_id
                              AND m.role = 'user'
                        )
                    )
                    ORDER BY updated_at ASC
                    LIMIT $2
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE harness_runs r
                SET status = 'failed',
                    error_code = 'RUN_ORPHANED',
                    error_message = 'Run had no worker lease and stopped updating',
                    completed_at = NOW(),
                    updated_at = NOW(),
                    version = version + 1
                FROM stale
                WHERE r.run_id = stale.run_id
                RETURNING r.run_id
                """,
                cutoff,
                max(1, limit),
            )
        return len(rows)

    async def request_run_cancel(self, run_id: str) -> bool:
        async with self._acquire() as conn:
            updated = await conn.fetchval(
                """
                UPDATE harness_runs
                SET cancel_requested = TRUE, updated_at = NOW()
                WHERE run_id = $1
                  AND status IN ('pending', 'running', 'waiting_approval')
                RETURNING run_id
                """,
                run_id,
            )
        return updated is not None

    async def cancel_pending_approvals(self, run_id: str) -> None:
        async with self._acquire() as conn:
            await conn.execute(
                """
                UPDATE harness_approvals
                SET status = 'cancelled'
                WHERE run_id = $1 AND status = 'pending'
                """,
                run_id,
            )

    async def append_run_event(self, event: StreamEvent) -> RunEvent:
        async with self._acquire() as conn, conn.transaction():
            return await self._append_run_event(conn, event)

    async def _append_run_event(self, conn: Any, event: StreamEvent) -> RunEvent:
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            f"event:{event.run_id}",
        )
        if event.event in TERMINAL_RUN_EVENTS:
            existing = await conn.fetchrow(
                """
                SELECT run_id, seq, event, step, data_json, created_at
                FROM harness_run_events
                WHERE run_id = $1 AND event = ANY($2::text[])
                ORDER BY seq DESC LIMIT 1
                """,
                event.run_id,
                list(TERMINAL_RUN_EVENTS),
            )
            if existing is not None:
                return self._row_to_run_event(existing)
        seq = await conn.fetchval(
            """
            SELECT COALESCE(MAX(seq), 0) + 1
            FROM harness_run_events
            WHERE run_id = $1
            """,
            event.run_id,
        )
        row = await conn.fetchrow(
            """
            INSERT INTO harness_run_events (
                run_id, seq, event, step, data_json, created_at
            )
            VALUES ($1, $2, $3, $4, $5::jsonb, $6)
            RETURNING run_id, seq, event, step, data_json, created_at
            """,
            event.run_id,
            int(seq),
            event.event,
            event.step,
            json.dumps(event.persistent_data(), ensure_ascii=False, default=str),
            event.timestamp,
        )
        return self._row_to_run_event(row)

    async def list_run_events(
        self,
        run_id: str,
        *,
        after_seq: int = 0,
        limit: int = 1000,
        tenant_id: str | None = None,
    ) -> list[RunEvent]:
        async with self._acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT e.run_id, e.seq, e.event, e.step, e.data_json, e.created_at
                FROM harness_run_events e
                JOIN harness_runs r ON r.run_id = e.run_id
                JOIN harness_sessions s ON s.session_id = r.session_id
                WHERE e.run_id = $1
                  AND e.seq > $2
                  AND ($4::text IS NULL OR s.tenant_id = $4)
                ORDER BY e.seq ASC
                LIMIT $3
                """,
                run_id,
                max(0, after_seq),
                max(1, min(limit, 5000)),
                tenant_id,
            )
        return [self._row_to_run_event(row) for row in rows]

    @staticmethod
    def _row_to_run_event(row: Any) -> RunEvent:
        return RunEvent(
            run_id=row["run_id"],
            seq=int(row["seq"]),
            event=row["event"],
            step=int(row["step"]),
            data=_decode_jsonb(row["data_json"], {}),
            created_at=row["created_at"],
        )

    async def save_checkpoint(self, checkpoint: Checkpoint) -> None:
        async with self._acquire() as conn:
            await conn.execute(
                """
                INSERT INTO harness_checkpoints (
                    checkpoint_id, run_id, session_id, step, status, state_json, created_at
                )
                VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)
                ON CONFLICT (run_id, step) DO UPDATE
                SET checkpoint_id = EXCLUDED.checkpoint_id,
                    status = EXCLUDED.status,
                    state_json = EXCLUDED.state_json,
                    created_at = EXCLUDED.created_at
                """,
                checkpoint.checkpoint_id,
                checkpoint.run_id,
                checkpoint.session_id,
                checkpoint.step,
                checkpoint.status.value,
                json.dumps(checkpoint.state, ensure_ascii=False),
                checkpoint.created_at,
            )

    async def list_checkpoints(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> list[Checkpoint]:
        async with self._acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT c.checkpoint_id, c.run_id, c.session_id, c.step, c.status,
                       c.state_json, c.created_at
                FROM harness_checkpoints c
                JOIN harness_sessions s ON s.session_id = c.session_id
                WHERE c.run_id = $1
                  AND ($2::text IS NULL OR s.tenant_id = $2)
                ORDER BY c.step ASC
                """,
                run_id,
                tenant_id,
            )
        return [self._row_to_checkpoint(r) for r in rows]

    async def get_latest_checkpoint(self, run_id: str) -> Checkpoint | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT checkpoint_id, run_id, session_id, step, status, state_json, created_at
                FROM harness_checkpoints
                WHERE run_id = $1
                ORDER BY step DESC
                LIMIT 1
                """,
                run_id,
            )
        return self._row_to_checkpoint(row) if row else None

    # --- Approvals ---
    async def create_approval(self, approval: ApprovalRequest) -> ApprovalRequest:
        async with self._acquire() as conn:
            await conn.execute(
                """
                INSERT INTO harness_approvals (
                    approval_id, run_id, session_id, step, tool_call_id, tool_name,
                    arguments_json, risk_level, reason, status, reviewer, review_comment,
                    created_at, decided_at, requester_id, expires_at, escalated_at,
                    requester_subject
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
                """,
                approval.approval_id,
                approval.run_id,
                approval.session_id,
                approval.step,
                approval.tool_call_id,
                approval.tool_name,
                json.dumps(approval.arguments, ensure_ascii=False),
                approval.risk_level.value,
                approval.reason,
                approval.status.value,
                approval.reviewer,
                approval.review_comment,
                approval.created_at,
                approval.decided_at,
                approval.requester_id,
                approval.expires_at,
                approval.escalated_at,
                approval.requester_subject,
            )
        return approval

    async def get_approval(
        self, approval_id: str, *, tenant_id: str | None = None
    ) -> ApprovalRequest | None:
        async with self._acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT a.approval_id, a.run_id, a.session_id, a.step, a.tool_call_id,
                       a.tool_name, a.arguments_json, a.risk_level, a.reason, a.status,
                       a.reviewer, a.review_comment, a.created_at, a.decided_at,
                       a.requester_id, a.requester_subject, a.expires_at, a.escalated_at
                FROM harness_approvals a
                JOIN harness_sessions s ON s.session_id = a.session_id
                WHERE a.approval_id = $1
                  AND ($2::text IS NULL OR s.tenant_id = $2)
                """,
                approval_id,
                tenant_id,
            )
        return self._row_to_approval(row) if row else None

    async def list_approvals(
        self,
        *,
        run_id: str | None = None,
        tenant_id: str | None = None,
        limit: int = 1000,
    ) -> list[ApprovalRequest]:
        params: list[Any] = [tenant_id]
        conditions = ["($1::text IS NULL OR s.tenant_id = $1)"]
        if run_id is not None:
            params.append(run_id)
            conditions.insert(0, f"a.run_id = ${len(params)}")
        where_clause = " AND ".join(conditions)
        async with self._acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT a.approval_id, a.run_id, a.session_id, a.step, a.tool_call_id,
                       a.tool_name, a.arguments_json, a.risk_level, a.reason, a.status,
                       a.reviewer, a.review_comment, a.created_at, a.decided_at,
                       a.requester_id, a.requester_subject, a.expires_at, a.escalated_at
                FROM harness_approvals a
                JOIN harness_sessions s ON s.session_id = a.session_id
                WHERE {where_clause}
                ORDER BY a.created_at ASC
                LIMIT $%d
                """ % (len(params) + 1),
                *params,
                max(1, min(limit, 5000)),
            )
        return [self._row_to_approval(r) for r in rows]

    async def _close_expired_approval_run(
        self,
        conn: Any,
        run_id: str,
        now: datetime,
        fallback_calls: list[Any],
    ) -> bool:
        run = await conn.fetchrow(
            """
            SELECT run_id, session_id, current_step, metadata
            FROM harness_runs
            WHERE run_id = $1 AND status = 'waiting_approval'
            FOR UPDATE
            """,
            run_id,
        )
        if run is None:
            return False
        metadata = _decode_jsonb(run["metadata"], {})
        pending = metadata.get("_pending_tool_calls") or []
        calls = pending or fallback_calls
        step = int(run["current_step"] or 0)
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            run["session_id"],
        )
        existing_rows = await conn.fetch(
            """
            SELECT tool_call_id
            FROM harness_messages
            WHERE run_id = $1
              AND role = 'tool'
              AND metadata->>'step' = $2
            """,
            run_id,
            str(step),
        )
        completed = {row["tool_call_id"] for row in existing_rows}
        inserted = False
        for call in calls:
            if isinstance(call, dict):
                tool_call_id = str(call.get("id") or "")
                tool_name = str(call.get("name") or "tool")
            elif hasattr(call, "tool_call_id"):
                tool_call_id = str(call.tool_call_id or "")
                tool_name = str(call.tool_name or "tool")
            else:
                tool_call_id = str(call["tool_call_id"] or "")
                tool_name = str(call["tool_name"] or "tool")
            if not tool_call_id or tool_call_id in completed:
                continue
            next_seq = await conn.fetchval(
                "SELECT COALESCE(MAX(seq_no), 0) + 1 "
                "FROM harness_messages WHERE session_id = $1",
                run["session_id"],
            )
            await conn.execute(
                """
                INSERT INTO harness_messages (
                    message_id, session_id, run_id, seq_no, role,
                    content, name, tool_call_id, tool_calls_json,
                    pinned, metadata, created_at
                )
                VALUES ($1, $2, $3, $4, 'tool', $5, $6, $7,
                        '[]'::jsonb, FALSE, $8::jsonb, $9)
                """,
                new_id("msg"),
                run["session_id"],
                run_id,
                int(next_seq),
                f"[审批过期] 工具调用 '{tool_name}' 未执行；如需继续请重新发起。",
                tool_name,
                tool_call_id,
                json.dumps(
                    {"approval_expired": True, "step": step},
                    ensure_ascii=False,
                ),
                now,
            )
            completed.add(tool_call_id)
            inserted = True
        if inserted:
            await conn.execute(
                "UPDATE harness_sessions SET updated_at = $2 WHERE session_id = $1",
                run["session_id"],
                now,
            )
        await conn.execute(
            """
            UPDATE harness_runs
            SET status = 'failed',
                error_code = 'APPROVAL_EXPIRED',
                error_message = 'Approval expired before a reviewer decision',
                completed_at = $2,
                updated_at = $2,
                version = version + 1
            WHERE run_id = $1 AND status = 'waiting_approval'
            """,
            run_id,
            now,
        )
        return True

    async def expire_pending_approvals(
        self,
        now: datetime,
        escalation_seconds: int = 0,
        *,
        tenant_id: str | None = None,
    ) -> int:
        async with self._admin_acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    UPDATE harness_approvals
                    SET status = 'expired', decided_at = $1
                    WHERE status = 'pending'
                      AND expires_at IS NOT NULL
                      AND expires_at <= $1
                      AND (
                          $2::text IS NULL
                          OR EXISTS (
                              SELECT 1 FROM harness_sessions s
                              WHERE s.session_id = harness_approvals.session_id
                                AND s.tenant_id = $2
                          )
                      )
                    RETURNING run_id, tool_call_id, tool_name
                    """,
                    now,
                    tenant_id,
                )
                if rows:
                    approvals_by_run: dict[str, list[Any]] = {}
                    for row in rows:
                        approvals_by_run.setdefault(row["run_id"], []).append(row)
                    for run_id, calls in approvals_by_run.items():
                        await self._close_expired_approval_run(conn, run_id, now, calls)
                if escalation_seconds > 0:
                    await conn.execute(
                        """
                        UPDATE harness_approvals
                        SET escalated_at = $1
                        WHERE status = 'pending'
                          AND escalated_at IS NULL
                          AND created_at <= $1::timestamptz - ($2 * INTERVAL '1 second')
                          AND (
                              $3::text IS NULL
                              OR EXISTS (
                                  SELECT 1 FROM harness_sessions s
                                  WHERE s.session_id = harness_approvals.session_id
                                    AND s.tenant_id = $3
                              )
                          )
                        """,
                        now,
                        escalation_seconds,
                        tenant_id,
                    )
        return len(rows)

    async def decide_approval(
        self, approval_id: str, decision: ApprovalDecision, *, resume_async: bool = False
    ) -> ApprovalRequest:
        new_status = (
            ApprovalStatus.APPROVED.value
            if decision.approved
            else ApprovalStatus.REJECTED.value
        )
        now = utc_now()
        expired = False
        row = None
        # A single connection/transaction: the old implementation called
        # get_approval() while already holding a pool connection, which can
        # self-deadlock a saturated pool (or a max_size=1 pool).
        async with self._acquire() as conn:
            async with conn.transaction():
                existing_row = await conn.fetchrow(
                    """
                    SELECT approval_id, run_id, session_id, step, tool_call_id,
                           tool_name, arguments_json, risk_level, reason, status,
                           reviewer, review_comment, created_at, decided_at,
                           requester_id, requester_subject, expires_at, escalated_at
                    FROM harness_approvals
                    WHERE approval_id = $1
                    FOR UPDATE
                    """,
                    approval_id,
                )
                if existing_row is None:
                    raise NotFoundError(f"Approval '{approval_id}' not found")
                existing = self._row_to_approval(existing_row)
                if existing.status != ApprovalStatus.PENDING:
                    raise ConcurrencyConflictError(
                        f"Approval '{approval_id}' already decided with status "
                        f"'{existing.status.value}'"
                    )
                if existing.expires_at is not None and existing.expires_at <= now:
                    await conn.execute(
                        """
                        UPDATE harness_approvals
                        SET status = 'expired', decided_at = $2
                        WHERE approval_id = $1 AND status = 'pending'
                        """,
                        approval_id,
                        now,
                    )
                    # Commit the expiry state + run closure first; raising
                    # inside the transaction would roll the status update back.
                    await self._close_expired_approval_run(
                        conn, existing.run_id, now, [existing]
                    )
                    expired = True
                else:
                    if resume_async:
                        queued = await conn.fetchval(
                            """
                            UPDATE harness_runs
                            SET metadata = jsonb_set(metadata, '{_harness_resume_in_worker}', 'true'),
                                version = version + 1, updated_at = NOW()
                            WHERE run_id = $1 AND status = 'waiting_approval'
                              AND metadata->>'_pending_approval_id' = $2
                              AND metadata->>'_execution_token' IS NULL
                              AND NOT cancel_requested
                            RETURNING run_id
                            """,
                            existing.run_id,
                            approval_id,
                        )
                        if queued is None:
                            raise ConcurrencyConflictError("Run cannot be queued for approval resume")
                    row = await conn.fetchrow(
                        """
                        UPDATE harness_approvals
                        SET status = $2,
                            reviewer = $3,
                            review_comment = $4,
                            decided_at = $5
                        WHERE approval_id = $1 AND status = 'pending'
                        RETURNING approval_id, run_id, session_id, step, tool_call_id,
                                  tool_name, arguments_json, risk_level, reason, status,
                                  reviewer, review_comment, created_at, decided_at,
                                  requester_id, requester_subject, expires_at, escalated_at
                        """,
                        approval_id,
                        new_status,
                        decision.reviewer,
                        decision.comment,
                        now,
                    )
            if expired:
                raise ApprovalExpiredError(f"Approval '{approval_id}' has expired")
            if row is None:  # defensive: row lock + WHERE status should prevent it
                raise ConcurrencyConflictError(
                    f"Approval '{approval_id}' is no longer pending"
                )
            return self._row_to_approval(row)

    # --- Traces ---
    async def save_trace_span(self, span: TraceSpan) -> None:
        async with self._acquire() as conn:
            await conn.execute(
                """
                INSERT INTO harness_trace_spans (
                    span_id, trace_id, parent_span_id, run_id, name, kind,
                    status, attributes_json, started_at, ended_at, duration_ms
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10, $11)
                """,
                span.span_id,
                span.trace_id,
                span.parent_span_id,
                span.run_id,
                span.name,
                span.kind,
                span.status,
                json.dumps(span.attributes, ensure_ascii=False, default=str),
                span.started_at,
                span.ended_at,
                span.duration_ms,
            )

    async def list_trace_spans(
        self, run_id: str, *, tenant_id: str | None = None
    ) -> list[TraceSpan]:
        async with self._acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT t.span_id, t.trace_id, t.parent_span_id, t.run_id, t.name,
                       t.kind, t.status, t.attributes_json, t.started_at,
                       t.ended_at, t.duration_ms
                FROM harness_trace_spans t
                JOIN harness_runs r ON r.run_id = t.run_id
                JOIN harness_sessions s ON s.session_id = r.session_id
                WHERE t.run_id = $1
                  AND ($2::text IS NULL OR s.tenant_id = $2)
                ORDER BY t.started_at ASC
                """,
                run_id,
                tenant_id,
            )
        return [self._row_to_span(r) for r in rows]

    # --- Row Mappers ---
    @staticmethod
    def _row_to_session(row: Any) -> Session:
        allowed_tools = _decode_jsonb(row["allowed_tools"], None)
        user_roles = _decode_jsonb(row["user_roles"], ["user"]) or ["user"]
        return Session(
            session_id=row["session_id"],
            tenant_id=row["tenant_id"],
            user_id=row["user_id"],
            title=row["title"],
            system_prompt=row["system_prompt"],
            allowed_tools=allowed_tools,
            user_roles=tuple(user_roles),
            metadata=_decode_jsonb(row["metadata"], {}),
            agent_id=_row_value(row, "agent_id"),
            agent_version=_row_value(row, "agent_version"),
            agent_spec=_decode_jsonb(_row_value(row, "agent_spec", {}), {}),
            agent_spec_hash=_row_value(row, "agent_spec_hash"),
            pii_vault=_decode_jsonb(row["pii_vault"], {}),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _row_to_message(row: Any) -> Message:
        raw_tcs = _decode_jsonb(row["tool_calls_json"], [])
        return Message(
            message_id=row["message_id"],
            run_id=row["run_id"],
            role=Role(row["role"]),
            content=row["content"],
            name=row["name"],
            tool_call_id=row["tool_call_id"],
            tool_calls=[ToolCall.from_dict(tc) for tc in raw_tcs],
            pinned=bool(row["pinned"]),
            metadata=_decode_jsonb(row["metadata"], {}),
            created_at=row["created_at"],
            seq_no=row["seq_no"],
        )

    @staticmethod
    def _row_to_run(row: Any) -> RunState:
        meta = dict(_decode_jsonb(row["metadata"], {}))
        pending_tcs = [ToolCall.from_dict(tc) for tc in meta.pop("_pending_tool_calls", [])]
        pending_appr = meta.pop("_pending_approval_id", None)
        budget = meta.pop("_budget", None)
        temperature = meta.pop("_temperature", None)
        tool_roles_raw = meta.pop("_tool_roles", None)
        tool_roles = (
            tuple(str(role) for role in tool_roles_raw)
            if isinstance(tool_roles_raw, list)
            else None
        )
        requester_subject = str(meta.pop("_requester_subject", "") or "")
        execution_deadline_at = meta.pop("_harness_deadline_at", None)
        execution_time_remaining = meta.pop("_harness_time_remaining", None)
        resume_in_worker = meta.pop("_harness_resume_in_worker", False)
        execution_token = meta.pop("_execution_token", None)
        execution_started_raw = meta.pop("_execution_started_at", None)
        execution_started = (
            datetime.fromisoformat(execution_started_raw)
            if isinstance(execution_started_raw, str)
            else execution_started_raw
        )
        return RunState(
            run_id=row["run_id"],
            session_id=row["session_id"],
            status=RunStatus(row["status"]),
            model=row["model"],
            temperature=float(temperature) if temperature is not None else None,
            current_step=int(row["current_step"]),
            version=int(row["version"]),
            input_text=row["input_text"],
            final_output=row["final_output"],
            error_code=row["error_code"],
            error_message=row["error_message"],
            usage=Usage.from_dict(_decode_jsonb(row["usage_json"], {})),
            pending_tool_calls=pending_tcs,
            pending_approval_id=pending_appr,
            metadata=meta,
            started_at=row["started_at"],
            updated_at=row["updated_at"],
            completed_at=row["completed_at"],
            cancel_requested=bool(row["cancel_requested"]),
            cancelled_at=row["cancelled_at"],
            lease_owner=row["lease_owner"],
            lease_expires_at=row["lease_expires_at"],
            lease_token=row["lease_token"],
            execution_token=execution_token,
            execution_started_at=execution_started,
            execution_deadline_at=execution_deadline_at,
            execution_time_remaining=execution_time_remaining,
            resume_in_worker=resume_in_worker is True,
            attempts=int(row["attempts"]),
            budget=dict(budget) if isinstance(budget, dict) else None,
            tool_roles=tool_roles,
            requester_subject=requester_subject,
        )

    @staticmethod
    def _row_to_checkpoint(row: Any) -> Checkpoint:
        return Checkpoint(
            checkpoint_id=row["checkpoint_id"],
            run_id=row["run_id"],
            session_id=row["session_id"],
            step=int(row["step"]),
            status=RunStatus(row["status"]),
            state=_decode_jsonb(row["state_json"], {}),
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_approval(row: Any) -> ApprovalRequest:
        return ApprovalRequest(
            approval_id=row["approval_id"],
            run_id=row["run_id"],
            session_id=row["session_id"],
            step=int(row["step"]),
            tool_call_id=row["tool_call_id"],
            tool_name=row["tool_name"],
            arguments=_decode_jsonb(row["arguments_json"], {}),
            risk_level=RiskLevel(row["risk_level"]),
            reason=row["reason"],
            requester_id=row["requester_id"],
            requester_subject=row["requester_subject"],
            expires_at=row["expires_at"],
            escalated_at=row["escalated_at"],
            status=ApprovalStatus(row["status"]),
            reviewer=row["reviewer"],
            review_comment=row["review_comment"],
            created_at=row["created_at"],
            decided_at=row["decided_at"],
        )

    @staticmethod
    def _row_to_idempotency(row: Any) -> IdempotencyRecord:
        return IdempotencyRecord(
            idempotency_key=row["idempotency_key"],
            tenant_id=row["tenant_id"],
            scope=row["scope"],
            request_hash=row["request_hash"],
            run_id=row["run_id"],
            created_at=row["created_at"],
        )

    @staticmethod
    def _row_to_tenant_quota(row: Any) -> TenantQuota:
        return TenantQuota(
            tenant_id=row["tenant_id"],
            max_concurrent_runs=int(row["max_concurrent_runs"]),
            max_requests_per_minute=int(row["max_requests_per_minute"]),
            max_tokens_per_day=int(row["max_tokens_per_day"]),
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _row_to_tenant_agent_grant(row: Any) -> TenantAgentGrant:
        versions = _decode_jsonb(row["versions"], []) or []
        return TenantAgentGrant(
            tenant_id=row["tenant_id"],
            agent_id=row["agent_id"],
            versions=tuple(str(version) for version in versions),
            enabled=bool(row["enabled"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _row_to_agent_spec(row: Any) -> StoredAgentSpec:
        return StoredAgentSpec(
            spec=AgentSpec.from_dict(_decode_jsonb(row["spec"], {})),
            status=row["status"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            created_by=row["created_by"],
        )

    @staticmethod
    def _row_to_tenant_usage(row: Any) -> TenantUsage:
        return TenantUsage(
            tenant_id=row["tenant_id"],
            usage_date=row["usage_date"],
            runs_count=int(row["runs_count"]),
            tokens_used=int(row["tokens_used"]),
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _row_to_api_key(row: Any) -> ApiKey:
        return ApiKey(
            key_id=row["key_id"],
            tenant_id=row["tenant_id"],
            name=row["name"],
            key_hash=row["key_hash"],
            roles=tuple(_decode_jsonb(row["roles"], ["user"])),
            active=bool(row["active"]),
            created_at=row["created_at"],
            last_used_at=row["last_used_at"],
            expires_at=row["expires_at"],
        )

    @staticmethod
    def _row_to_invocation(row: Any) -> ToolInvocation:
        return ToolInvocation(
            invocation_id=row["invocation_id"],
            run_id=row["run_id"],
            session_id=row["session_id"],
            tool_call_id=row["tool_call_id"],
            tool_name=row["tool_name"],
            idempotency_key=row["idempotency_key"],
            status=row["status"],
            output=row["output"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _row_to_span(row: Any) -> TraceSpan:
        return TraceSpan(
            span_id=row["span_id"],
            trace_id=row["trace_id"],
            parent_span_id=row["parent_span_id"],
            run_id=row["run_id"],
            name=row["name"],
            kind=row["kind"],
            status=row["status"],
            attributes=_decode_jsonb(row["attributes_json"], {}),
            started_at=row["started_at"],
            ended_at=row["ended_at"],
            duration_ms=row["duration_ms"],
        )
