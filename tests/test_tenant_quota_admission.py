"""租户并发配额的准入必须原子：上限判断与新 Run 写入在同一事务。

任务卡 1 回归。修复前同一租户的两个请求可以同时通过配额检查，随后各写入
一条 Run；这里用两个应用实例、独立连接池和并发上限 1 复现，并覆盖验收表
里的回放、改体冲突、释放后重试与跨租户独立。
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import unittest
import uuid
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit

import asyncpg
import httpx

from agent_harness.config import HarnessSettings
from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.errors import TenantQuotaExceededError
from agent_harness.core.metrics import METRICS
from agent_harness.core.tenant_context import tenant_context
from agent_harness.core.types import (
    ApiKey,
    Message,
    Role,
    RunState,
    RunStatus,
    Session,
    TenantQuota,
    utc_now,
)
from agent_harness.providers.mock import MockProvider
from agent_harness.rls import setup_rls_role
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.base import StorageBackend
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.storage.postgres import PostgresStorage

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5433/postgres"
MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"

ACTIVE_STATUSES = (
    RunStatus.PENDING,
    RunStatus.RUNNING,
    RunStatus.WAITING_APPROVAL,
)


def _settings(backend: str) -> HarnessSettings:
    # Worker 停用：活跃 Run 停在 PENDING，计数不受状态转换干扰。
    return HarnessSettings(
        storage_backend=backend,
        provider="mock",
        auth_required=True,
        worker_enabled=False,
        maintenance_enabled=False,
    )


def _build_app(storage: StorageBackend, backend: str):
    container = build_container(
        settings=_settings(backend),
        storage=storage,
        provider=MockProvider(),
    )
    return create_app(container)


async def _seed_tenant(
    storage: StorageBackend, tenant_id: str, *, max_concurrent_runs: int = 1
) -> dict[str, str]:
    raw_key = generate_api_key(tenant_id)
    await storage.create_api_key(
        ApiKey(
            tenant_id=tenant_id,
            name="quota-admission",
            key_hash=hash_api_key(raw_key),
            roles=("ops",),
        )
    )
    await storage.set_tenant_quota(
        TenantQuota(tenant_id=tenant_id, max_concurrent_runs=max_concurrent_runs)
    )
    return {"X-API-Key": raw_key}


async def _post(
    app,
    path: str,
    headers: dict[str, str],
    body: dict,
) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://harness.test"
    ) as client:
        return await client.post(path, headers=headers, json=body)


async def _get(app, path: str) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://harness.test"
    ) as client:
        return await client.get(path)


@contextlib.contextmanager
def _count_barrier(storage: StorageBackend, barrier: asyncio.Barrier):
    """让请求都先通过应用层预检查，把竞态压到入库那一刻。

    屏障只包住预检查用的 ``count_active_runs``，不进入修复后的事务临界区：
    修复后验收必须在事务内串行，而不是靠测试屏障串行。两个应用实例共用一个
    屏障，这样即使它们各持独立连接池也能对齐到同一点。
    """

    original = storage.count_active_runs

    async def counting(tenant_id: str) -> int:
        active = await original(tenant_id)
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return active

    storage.count_active_runs = counting  # type: ignore[method-assign]
    try:
        yield
    finally:
        storage.count_active_runs = original  # type: ignore[method-assign]


async def _complete_run(storage: StorageBackend, run_id: str) -> None:
    run = await storage.get_run(run_id)
    run.status = RunStatus.COMPLETED
    run.final_output = "done"
    await storage.update_run(run, expected_version=run.version)


class TestTenantAdmissionInMemory(unittest.IsolatedAsyncioTestCase):
    """内存后端必须覆盖与 PostgreSQL 相同的业务语义。"""

    async def asyncSetUp(self) -> None:
        self.storage = InMemoryStorage()
        self.headers = await _seed_tenant(self.storage, "acme")
        self.app = _build_app(self.storage, "memory")

    async def test_storage_rejects_over_limit_without_partial_rows(self) -> None:
        session = await self.storage.create_session(
            Session(tenant_id="acme", title="admission")
        )
        await self.storage.create_run_with_input(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="first"),
            None,
            tenant_concurrency_limit=1,
        )
        with self.assertRaises(TenantQuotaExceededError) as raised:
            await self.storage.create_run_with_input(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                Message(role=Role.USER, content="second"),
                None,
                tenant_concurrency_limit=1,
            )
        self.assertEqual(raised.exception.code, "TENANT_CONCURRENCY_EXCEEDED")
        self.assertEqual(raised.exception.details["limit"], 1)
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)
        messages = await self.storage.list_messages(session.session_id)
        self.assertEqual([item.content for item in messages], ["first"])

    async def test_terminal_run_releases_the_slot(self) -> None:
        session = await self.storage.create_session(
            Session(tenant_id="acme", title="release")
        )
        first = await self.storage.create_run_with_input(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="first"),
            None,
            tenant_concurrency_limit=1,
        )
        await _complete_run(self.storage, first.run_id)
        second = await self.storage.create_run_with_input(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="second"),
            None,
            tenant_concurrency_limit=1,
        )
        self.assertNotEqual(first.run_id, second.run_id)
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)

    async def test_failed_and_cancelled_runs_release_the_slot(self) -> None:
        for terminal_status in (RunStatus.FAILED, RunStatus.CANCELLED):
            storage = InMemoryStorage()
            await _seed_tenant(storage, "acme")
            session = await storage.create_session(
                Session(tenant_id="acme", title=f"release-{terminal_status.value}")
            )
            first = await storage.create_run_with_input(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                Message(role=Role.USER, content="first"),
                None,
                tenant_concurrency_limit=1,
            )
            first.status = terminal_status
            first.completed_at = utc_now()
            await storage.update_run(first, expected_version=first.version)
            second = await storage.create_run_with_input(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                Message(role=Role.USER, content="second"),
                None,
                tenant_concurrency_limit=1,
            )
            self.assertNotEqual(second.run_id, first.run_id)

    async def test_other_tenants_are_not_affected(self) -> None:
        acme_session = await self.storage.create_session(
            Session(tenant_id="acme", title="acme-full")
        )
        await self.storage.create_run_with_input(
            RunState(session_id=acme_session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="acme"),
            None,
            tenant_concurrency_limit=1,
        )
        globex_session = await self.storage.create_session(
            Session(tenant_id="globex", title="globex")
        )
        created = await self.storage.create_run_with_input(
            RunState(session_id=globex_session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="globex"),
            None,
            tenant_concurrency_limit=1,
        )
        self.assertEqual(created.session_id, globex_session.session_id)
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)
        self.assertEqual(await self.storage.count_active_runs("globex"), 1)

    async def test_two_app_instances_admit_only_one_run(self) -> None:
        first = await self.storage.create_session(
            Session(tenant_id="acme", title="race-a")
        )
        second = await self.storage.create_session(
            Session(tenant_id="acme", title="race-b")
        )
        app_a = _build_app(self.storage, "memory")
        app_b = _build_app(self.storage, "memory")
        METRICS.reset()
        try:
            with _count_barrier(self.storage, asyncio.Barrier(2)):
                responses = await asyncio.gather(
                    _post(
                        app_a,
                        "/v1/runs/async",
                        {**self.headers, "Idempotency-Key": "race-a"},
                        {"session_id": first.session_id, "input": "hello"},
                    ),
                    _post(
                        app_b,
                        "/v1/runs/async",
                        {**self.headers, "Idempotency-Key": "race-b"},
                        {"session_id": second.session_id, "input": "hello"},
                    ),
                )
            metrics_text = (await _get(app_a, "/metrics")).text
        finally:
            METRICS.reset()
        self.assertEqual(sorted(item.status_code for item in responses), [202, 429])
        # 无论拒绝来自预检查还是事务内判断，每个被拒请求只计一次。
        self.assertIn(
            'harness_quota_rejections_total{reason="concurrency",tenant="acme"} 1',
            metrics_text,
        )
        limited = next(item for item in responses if item.status_code == 429)
        self.assertEqual(
            limited.json()["error"]["code"], "TENANT_CONCURRENCY_EXCEEDED"
        )
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)
        self.assertEqual(len(self.storage._runs), 1)

    async def test_stream_and_sync_reject_before_doing_work(self) -> None:
        active_session = await self.storage.create_session(
            Session(tenant_id="acme", title="healthy")
        )
        await self.storage.create_run_with_input(
            RunState(session_id=active_session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="busy"),
            None,
            tenant_concurrency_limit=1,
        )
        other = await self.storage.create_session(
            Session(tenant_id="acme", title="other")
        )
        for path in ("/v1/runs", "/v1/runs/stream"):
            response = await _post(
                self.app,
                path,
                {**self.headers, "Idempotency-Key": f"reject-{path}"},
                {"session_id": other.session_id, "input": "hello"},
            )
            self.assertEqual(response.status_code, 429, (path, response.text))
            self.assertEqual(
                response.json()["error"]["code"], "TENANT_CONCURRENCY_EXCEEDED"
            )
        # 流式入口在响应头之前拒绝，不会留下半条 Run。
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)
        self.assertEqual(len(self.storage._runs), 1)


class TestAdmissionAcceptanceInMemory(unittest.IsolatedAsyncioTestCase):
    """验收表：满额回放、改体冲突、被拒请求释放后重试、跨租户独立。"""

    async def asyncSetUp(self) -> None:
        self.storage = InMemoryStorage()
        self.headers = await _seed_tenant(self.storage, "acme")
        self.app = _build_app(self.storage, "memory")
        self.session_a = await self.storage.create_session(
            Session(tenant_id="acme", title="acceptance-a")
        )
        self.session_b = await self.storage.create_session(
            Session(tenant_id="acme", title="acceptance-b")
        )
        self.payload = {"session_id": self.session_a.session_id, "input": "hello"}

    async def test_idempotent_replay_and_payload_conflict_at_the_limit(self) -> None:
        accepted = await _post(
            self.app,
            "/v1/runs/async",
            {**self.headers, "Idempotency-Key": "accepted"},
            self.payload,
        )
        self.assertEqual(accepted.status_code, 202, accepted.text)
        run_id = accepted.json()["run_id"]

        replay = await _post(
            self.app,
            "/v1/runs/async",
            {**self.headers, "Idempotency-Key": "accepted"},
            self.payload,
        )
        self.assertEqual(replay.status_code, 202, replay.text)
        self.assertEqual(replay.json()["run_id"], run_id)

        conflict = await _post(
            self.app,
            "/v1/runs/async",
            {**self.headers, "Idempotency-Key": "accepted"},
            {**self.payload, "input": "different"},
        )
        self.assertEqual(conflict.status_code, 409, conflict.text)
        self.assertEqual(
            conflict.json()["error"]["code"], "IDEMPOTENCY_PAYLOAD_MISMATCH"
        )
        self.assertEqual(len(self.storage._runs), 1)

    async def test_rejected_request_can_retry_with_its_own_key(self) -> None:
        accepted = await _post(
            self.app,
            "/v1/runs/async",
            {**self.headers, "Idempotency-Key": "winner"},
            self.payload,
        )
        self.assertEqual(accepted.status_code, 202, accepted.text)

        rejected = await _post(
            self.app,
            "/v1/runs/async",
            {**self.headers, "Idempotency-Key": "loser"},
            {"session_id": self.session_b.session_id, "input": "hello"},
        )
        self.assertEqual(rejected.status_code, 429, rejected.text)
        # 被拒请求自己的幂等预留必须清理，不能挡住重试。
        self.assertIsNone(
            await self.storage.get_idempotency_record("acme", "run.create", "loser")
        )

        await _complete_run(self.storage, accepted.json()["run_id"])
        retried = await _post(
            self.app,
            "/v1/runs/async",
            {**self.headers, "Idempotency-Key": "loser"},
            {"session_id": self.session_b.session_id, "input": "hello"},
        )
        self.assertEqual(retried.status_code, 202, retried.text)
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)

    async def test_cross_tenant_and_same_session_serialization_still_hold(self) -> None:
        globex_headers = await _seed_tenant(
            self.storage, "globex", max_concurrent_runs=0
        )
        # globex 没有并发上限；acme 已满也不影响它。
        await self.storage.create_run_with_input(
            RunState(session_id=self.session_a.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="acme-busy"),
            None,
            tenant_concurrency_limit=1,
        )
        globex_session = await self.storage.create_session(
            Session(tenant_id="globex", title="globex")
        )
        globex_run = await _post(
            self.app,
            "/v1/runs/async",
            {**globex_headers, "Idempotency-Key": "globex-1"},
            {"session_id": globex_session.session_id, "input": "hello"},
        )
        self.assertEqual(globex_run.status_code, 202, globex_run.text)

        # 同租户不同 session、没有并发配额时，Session 级串行仍然生效。
        plain_headers = await _seed_tenant(
            self.storage, "initech", max_concurrent_runs=0
        )
        session = await self.storage.create_session(
            Session(tenant_id="initech", title="single-run")
        )
        responses = await asyncio.gather(
            _post(
                self.app,
                "/v1/runs/async",
                {**plain_headers, "Idempotency-Key": "same-session-1"},
                {"session_id": session.session_id, "input": "one"},
            ),
            _post(
                self.app,
                "/v1/runs/async",
                {**plain_headers, "Idempotency-Key": "same-session-2"},
                {"session_id": session.session_id, "input": "two"},
            ),
        )
        self.assertEqual(
            sorted(item.status_code for item in responses), [202, 409]
        )
        busy = next(item for item in responses if item.status_code == 409)
        self.assertEqual(busy.json()["error"]["code"], "SESSION_BUSY")


class PostgresTestBase(unittest.IsolatedAsyncioTestCase):
    """每个用例使用独立 schema；数据库不可用时 skip。"""

    async def asyncSetUp(self) -> None:
        self.dsn = os.getenv("HARNESS_TEST_PG_DSN", DEFAULT_DSN)
        self.schema = f"harness_test_{uuid.uuid4().hex[:8]}"
        try:
            admin = await asyncio.wait_for(asyncpg.connect(self.dsn), timeout=2.0)
        except Exception as exc:  # pragma: no cover - 依赖本机 PostgreSQL
            self.skipTest(f"PostgreSQL 不可用 ({self.dsn}): {exc}")
            return
        try:
            await admin.execute(f'CREATE SCHEMA "{self.schema}"')
        finally:
            await admin.close()
        self.pool = await asyncpg.create_pool(
            self.dsn,
            min_size=1,
            max_size=5,
            server_settings={"search_path": f'"{self.schema}"'},
        )
        self.storage = PostgresStorage(self.dsn, pool=self.pool)
        await self.storage.apply_migrations(MIGRATIONS_DIR)
        self.other_pool = None

    async def asyncTearDown(self) -> None:
        if getattr(self, "other_pool", None) is not None:
            await self.other_pool.close()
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


class TestPostgresAdmission(PostgresTestBase):
    """PostgreSQL：上限判断与 Run/输入消息/Vault 在同一事务。"""

    async def test_limit_is_enforced_inside_the_insert_transaction(self) -> None:
        session = await self.storage.create_session(
            Session(tenant_id="acme", title="pg-admission")
        )
        await self.storage.create_run_with_input(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            Message(role=Role.USER, content="first"),
            {"forward_map": {"13812345678": "[PHONE_1]"}},
            tenant_concurrency_limit=1,
        )
        with self.assertRaises(TenantQuotaExceededError) as raised:
            await self.storage.create_run_with_input(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                Message(role=Role.USER, content="second"),
                None,
                tenant_concurrency_limit=1,
            )
        self.assertEqual(raised.exception.code, "TENANT_CONCURRENCY_EXCEEDED")
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)
        messages = await self.storage.list_messages(session.session_id)
        self.assertEqual([item.content for item in messages], ["first"])

    async def test_two_connection_pools_racing_submissions_admit_one(self) -> None:
        session_a = await self.storage.create_session(
            Session(tenant_id="acme", title="pg-race-a")
        )
        session_b = await self.storage.create_session(
            Session(tenant_id="acme", title="pg-race-b")
        )
        self.other_pool = await asyncpg.create_pool(
            self.dsn,
            min_size=1,
            max_size=5,
            server_settings={"search_path": f'"{self.schema}"'},
        )
        second_storage = PostgresStorage(self.dsn, pool=self.other_pool)

        async def submit(storage: StorageBackend, session: Session) -> str:
            try:
                await storage.create_run_with_input(
                    RunState(session_id=session.session_id, status=RunStatus.PENDING),
                    Message(role=Role.USER, content="race"),
                    None,
                    tenant_concurrency_limit=1,
                )
            except TenantQuotaExceededError as exc:
                return exc.code
            return "created"

        results = await asyncio.gather(
            submit(self.storage, session_a),
            submit(second_storage, session_b),
        )
        self.assertEqual(sorted(results), ["TENANT_CONCURRENCY_EXCEEDED", "created"])
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)

    async def test_replay_and_sync_stream_rejection_on_postgres(self) -> None:
        headers = await _seed_tenant(self.storage, "acme")
        session_a = await self.storage.create_session(
            Session(tenant_id="acme", title="pg-acceptance-a")
        )
        session_b = await self.storage.create_session(
            Session(tenant_id="acme", title="pg-acceptance-b")
        )
        app = _build_app(self.storage, "postgres")
        payload = {"session_id": session_a.session_id, "input": "hello"}

        accepted = await _post(
            app,
            "/v1/runs/async",
            {**headers, "Idempotency-Key": "pg-accepted"},
            payload,
        )
        self.assertEqual(accepted.status_code, 202, accepted.text)
        run_id = accepted.json()["run_id"]

        replay = await _post(
            app,
            "/v1/runs/async",
            {**headers, "Idempotency-Key": "pg-accepted"},
            payload,
        )
        self.assertEqual(replay.status_code, 202, replay.text)
        self.assertEqual(replay.json()["run_id"], run_id)

        conflict = await _post(
            app,
            "/v1/runs/async",
            {**headers, "Idempotency-Key": "pg-accepted"},
            {**payload, "input": "different"},
        )
        self.assertEqual(conflict.status_code, 409, conflict.text)
        self.assertEqual(
            conflict.json()["error"]["code"], "IDEMPOTENCY_PAYLOAD_MISMATCH"
        )

        # 同步与流式入口走同一条准入边界，拒绝发生在响应头/执行之前。
        for path in ("/v1/runs", "/v1/runs/stream"):
            rejected = await _post(
                app,
                path,
                {**headers, "Idempotency-Key": f"pg-reject-{path}"},
                {"session_id": session_b.session_id, "input": "hello"},
            )
            self.assertEqual(rejected.status_code, 429, (path, rejected.text))
            self.assertEqual(
                rejected.json()["error"]["code"], "TENANT_CONCURRENCY_EXCEEDED"
            )
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)
        total = await self.pool.fetchval("SELECT COUNT(*) FROM harness_runs")
        self.assertEqual(total, 1)

    async def test_two_app_instances_and_independent_pools_admit_one_run(self) -> None:
        headers = await _seed_tenant(self.storage, "acme")
        first = await self.storage.create_session(
            Session(tenant_id="acme", title="http-race-a")
        )
        second = await self.storage.create_session(
            Session(tenant_id="acme", title="http-race-b")
        )
        self.other_pool = await asyncpg.create_pool(
            self.dsn,
            min_size=1,
            max_size=5,
            server_settings={"search_path": f'"{self.schema}"'},
        )
        second_storage = PostgresStorage(self.dsn, pool=self.other_pool)
        app_a = _build_app(self.storage, "postgres")
        app_b = _build_app(second_storage, "postgres")
        barrier = asyncio.Barrier(2)
        with _count_barrier(self.storage, barrier), _count_barrier(
            second_storage, barrier
        ):
            responses = await asyncio.gather(
                _post(
                    app_a,
                    "/v1/runs/async",
                    {**headers, "Idempotency-Key": "pg-race-a"},
                    {"session_id": first.session_id, "input": "hello"},
                ),
                _post(
                    app_b,
                    "/v1/runs/async",
                    {**headers, "Idempotency-Key": "pg-race-b"},
                    {"session_id": second.session_id, "input": "hello"},
                ),
            )
        self.assertEqual(sorted(item.status_code for item in responses), [202, 429])
        limited = next(item for item in responses if item.status_code == 429)
        self.assertEqual(
            limited.json()["error"]["code"], "TENANT_CONCURRENCY_EXCEEDED"
        )
        self.assertEqual(await self.storage.count_active_runs("acme"), 1)
        run_count = await self.other_pool.fetchval(
            "SELECT COUNT(*) FROM harness_runs WHERE status = ANY($1::text[])",
            [status.value for status in ACTIVE_STATUSES],
        )
        self.assertEqual(run_count, 1)


class TestPostgresAdmissionAppRole(PostgresTestBase):
    """受限（非 owner）应用角色下，新的准入查询同样可用且受 RLS 约束。"""

    async def test_tenant_cap_is_enforced_for_rls_app_role(self) -> None:
        role = f"harness_app_{uuid.uuid4().hex[:8]}"
        password = "test-password"
        await setup_rls_role(self.dsn, role, password, schema=self.schema)
        parts = urlsplit(self.dsn)
        host = parts.hostname or "localhost"
        port = f":{parts.port}" if parts.port else ""
        app_dsn = urlunsplit(
            (
                parts.scheme or "postgresql",
                f"{role}:{quote(password, safe='')}@{host}{port}",
                parts.path,
                "",
                "",
            )
        )
        app_pool = await asyncpg.create_pool(
            app_dsn,
            min_size=1,
            max_size=2,
            server_settings={"search_path": f'"{self.schema}"'},
        )
        try:
            app_storage = PostgresStorage(self.dsn, pool=self.pool, app_pool=app_pool)
            with tenant_context("acme"):
                session = await app_storage.create_session(
                    Session(tenant_id="acme", title="rls-quota")
                )
                await app_storage.create_run_with_input(
                    RunState(session_id=session.session_id, status=RunStatus.PENDING),
                    Message(role=Role.USER, content="[PHONE_1]"),
                    {"forward_map": {"13812345678": "[PHONE_1]"}},
                    tenant_concurrency_limit=1,
                )
                with self.assertRaises(TenantQuotaExceededError) as raised:
                    await app_storage.create_run_with_input(
                        RunState(
                            session_id=session.session_id, status=RunStatus.PENDING
                        ),
                        Message(role=Role.USER, content="[PHONE_1]"),
                        None,
                        tenant_concurrency_limit=1,
                    )
                self.assertEqual(
                    raised.exception.code, "TENANT_CONCURRENCY_EXCEEDED"
                )
                self.assertEqual(await app_storage.count_active_runs("acme"), 1)
                messages = await app_storage.list_messages(session.session_id)
                self.assertEqual([item.content for item in messages], ["[PHONE_1]"])
        finally:
            await app_pool.close()
            admin = await asyncpg.connect(self.dsn)
            try:
                await admin.execute(f'DROP OWNED BY "{role}"')
                await admin.execute(f'DROP ROLE IF EXISTS "{role}"')
            finally:
                await admin.close()


if __name__ == "__main__":
    unittest.main()
