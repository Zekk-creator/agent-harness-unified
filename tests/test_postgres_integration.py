"""真实 PostgreSQL 集成测试：并发消息序号、乐观锁、会话治理字段、vault 与工件。

默认尝试 localhost:5433；可通过 HARNESS_TEST_PG_DSN 覆盖。数据库不可用时自动 skip。
每个用例创建独立的临时 schema，结束后 DROP SCHEMA CASCADE。
"""

from __future__ import annotations

import asyncio
import os
from datetime import timedelta
import unittest
from unittest.mock import patch
import uuid
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit

import asyncpg

from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.maintenance import MaintenanceService
from agent_harness.core.tenant_context import tenant_context
from agent_harness.rls import setup_rls_role
from agent_harness.core.pii import VaultCipher
from agent_harness.core.rotation import VaultKeyRotation
from agent_harness.core.errors import (
    ApprovalExpiredError,
    ConcurrencyConflictError,
    ConflictError,
)
from agent_harness.core.spec import AgentSpec, StoredAgentSpec
from agent_harness.core.types import (
    ApiKey,
    ApprovalDecision,
    ApprovalRequest,
    IdempotencyRecord,
    ApprovalStatus,
    Message,
    RiskLevel,
    Role,
    RunState,
    RunStatus,
    Session,
    TenantAgentGrant,
    TenantQuota,
    ToolCall,
    ToolInvocation,
    StreamEvent,
    utc_now,
)
from agent_harness.storage.postgres import PostgresStorage

DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5433/postgres"
MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


class TestPostgresIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.dsn = os.getenv("HARNESS_TEST_PG_DSN", DEFAULT_DSN)
        self.schema = f"harness_test_{uuid.uuid4().hex[:8]}"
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
            max_size=5,
            server_settings={"search_path": f'"{self.schema}"'},
        )
        self.storage = PostgresStorage(self.dsn, pool=self.pool)
        await self.storage.apply_migrations(MIGRATIONS_DIR)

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

    async def test_terminal_event_and_run_state_commit_together(self) -> None:
        session = await self.storage.create_session(Session())
        run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        run.status = RunStatus.COMPLETED
        run.final_output = "[EMAIL_1]"
        with patch.object(self.storage, "_append_run_event", side_effect=OSError("event write")):
            with self.assertRaises(OSError):
                await self.storage.update_run(run, expected_version=run.version)
        self.assertEqual((await self.storage.get_run(run.run_id)).status, RunStatus.RUNNING)
        self.assertEqual(await self.storage.list_run_events(run.run_id), [])

        await self.storage.update_run(run, expected_version=run.version)
        events = await self.storage.list_run_events(run.run_id)
        self.assertEqual([event.event for event in events], ["run.completed"])
        self.assertNotIn("output", events[0].data)

    async def test_approval_can_be_claimed_and_reclaimed_by_worker(self) -> None:
        session = await self.storage.create_session(Session())
        run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.WAITING_APPROVAL)
        )
        approval = await self.storage.create_approval(ApprovalRequest(
            run_id=run.run_id, session_id=session.session_id,
            tool_call_id="test-call", tool_name="write",
            step=1, arguments={}, risk_level=RiskLevel.HIGH,
        ))
        run.pending_approval_id = approval.approval_id
        await self.storage.update_run(run, expected_version=run.version)
        self.assertIsNone(await self.storage.claim_pending_run("worker-a", 30))
        await self.storage.decide_approval(
            approval.approval_id, ApprovalDecision(approved=True), resume_async=True
        )
        first = await self.storage.claim_pending_run("worker-a", 30)
        self.assertEqual(first.status, RunStatus.WAITING_APPROVAL)
        self.assertTrue(first.resume_in_worker)
        self.assertTrue(await self.storage.renew_run_lease(run.run_id, "worker-a", first.lease_token, 30))
        self.assertIsNone(await self.storage.claim_pending_run("worker-b", 30))
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE harness_runs SET lease_expires_at = NOW() - INTERVAL '1 second' WHERE run_id = $1",
                run.run_id,
            )
        second = await self.storage.claim_pending_run("worker-b", 30)
        self.assertNotEqual(first.lease_token, second.lease_token)
        with self.assertRaises(ConcurrencyConflictError):
            await self.storage.update_run(first, expected_version=first.version)

    async def test_concurrent_message_sequence_is_unique(self) -> None:
        session = await self.storage.create_session(Session(title="pg-concurrency"))

        async def append(index: int) -> None:
            await self.storage.append_message(
                session.session_id, Message(role=Role.USER, content=f"m{index}")
            )

        await asyncio.gather(*(append(index) for index in range(20)))

        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT seq_no FROM harness_messages WHERE session_id = $1 ORDER BY seq_no",
                session.session_id,
            )
        seqs = [row["seq_no"] for row in rows]
        self.assertEqual(seqs, list(range(1, 21)))

    async def test_optimistic_lock_governance_vault_and_artifact(self) -> None:
        session = await self.storage.create_session(
            Session(
                title="pg-state",
                allowed_tools=["calculator"],
                user_roles=("ops", "admin"),
            )
        )
        loaded = await self.storage.get_session(session.session_id)
        self.assertIsNotNone(loaded)
        self.assertEqual(loaded.allowed_tools, ["calculator"])
        self.assertEqual(loaded.user_roles, ("ops", "admin"))

        run = RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        run = await self.storage.create_run(run)
        updated = await self.storage.update_run(run, expected_version=run.version)
        self.assertEqual(updated.version, 2)
        with self.assertRaises(ConcurrencyConflictError):
            await self.storage.update_run(run, expected_version=1)

        vault = {
            "forward_map": {"13812345678": "[PHONE_1]"},
            "reverse_map": {"[PHONE_1]": "13812345678"},
            "counters": {"PHONE": 1},
        }
        await self.storage.save_session_vault(session.session_id, vault)
        loaded = await self.storage.get_session(session.session_id)
        self.assertEqual(loaded.pii_vault, vault)

        artifact_id = await self.storage.save_artifact(
            session.session_id, run.run_id, "hello world"
        )
        self.assertEqual(
            await self.storage.read_artifact(artifact_id, session.session_id, 6, 5),
            ("world", 11),
        )
        self.assertIsNone(
            await self.storage.read_artifact(artifact_id, "other-session", 0, 5)
        )

        invocation = ToolInvocation(
            run_id=run.run_id,
            session_id=session.session_id,
            tool_call_id="call-1",
            tool_name="danger",
            idempotency_key=f"{run.run_id}:call-1",
        )
        self.assertIsNone(await self.storage.begin_tool_invocation(invocation))
        existing = await self.storage.begin_tool_invocation(invocation)
        self.assertIsNotNone(existing)
        self.assertEqual(existing.status, "started")
        await self.storage.finish_tool_invocation(
            run.run_id, "call-1", "succeeded", "output"
        )
        finished = await self.storage.get_tool_invocation(run.run_id, "call-1")
        self.assertIsNotNone(finished)
        self.assertEqual(finished.status, "succeeded")
        self.assertEqual(finished.output, "output")

        raw_key = generate_api_key("acme")
        api_key = ApiKey(
            tenant_id="acme",
            name="pg-key",
            key_hash=hash_api_key(raw_key),
            roles=("ops",),
        )
        created = await self.storage.create_api_key(api_key)
        self.assertEqual(created.key_id, api_key.key_id)
        found = await self.storage.get_api_key_by_hash(hash_api_key(raw_key))
        self.assertIsNotNone(found)
        self.assertEqual(found.roles, ("ops",))
        await self.storage.touch_api_key(api_key.key_id)
        touched = await self.storage.get_api_key_by_hash(hash_api_key(raw_key))
        self.assertIsNotNone(touched.last_used_at)
        await self.storage.revoke_api_key(api_key.key_id)
        revoked = await self.storage.get_api_key_by_hash(hash_api_key(raw_key))
        self.assertFalse(revoked.active)

        now = utc_now()
        expired_approval = await self.storage.create_approval(
            ApprovalRequest(
                run_id=run.run_id,
                session_id=session.session_id,
                step=2,
                tool_call_id="call-expired",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
                expires_at=now - timedelta(seconds=1),
            )
        )
        with self.assertRaises(ApprovalExpiredError):
            await self.storage.decide_approval(
                expired_approval.approval_id,
                ApprovalDecision(approved=True, reviewer="u2"),
            )
        expired_loaded = await self.storage.get_approval(expired_approval.approval_id)
        self.assertEqual(expired_loaded.status, ApprovalStatus.EXPIRED)

        escalation_approval = await self.storage.create_approval(
            ApprovalRequest(
                run_id=run.run_id,
                session_id=session.session_id,
                step=3,
                tool_call_id="call-escalate",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
                created_at=now - timedelta(seconds=120),
                expires_at=now + timedelta(hours=1),
            )
        )
        await self.storage.expire_pending_approvals(now, 60)
        escalated = await self.storage.get_approval(escalation_approval.approval_id)
        self.assertIsNotNone(escalated.escalated_at)

        quota = TenantQuota(
            tenant_id="acme",
            max_concurrent_runs=3,
            max_requests_per_minute=20,
            max_tokens_per_day=1000,
        )
        saved_quota = await self.storage.set_tenant_quota(quota)
        self.assertEqual(saved_quota.max_tokens_per_day, 1000)
        loaded_quota = await self.storage.get_tenant_quota("acme")
        self.assertIsNotNone(loaded_quota)
        self.assertEqual(loaded_quota.max_concurrent_runs, 3)

        window = utc_now().replace(second=0, microsecond=0)
        self.assertEqual(await self.storage.increment_rate_limit("acme", window), 1)
        self.assertEqual(await self.storage.increment_rate_limit("acme", window), 2)

        usage = await self.storage.add_tenant_usage(
            "acme", utc_now().date(), runs_delta=1, tokens_delta=42
        )
        self.assertEqual(usage.tokens_used, 42)
        loaded_usage = await self.storage.get_tenant_usage("acme", utc_now().date())
        self.assertEqual(loaded_usage.tokens_used, 42)

        record = IdempotencyRecord(
            idempotency_key="pg-key",
            tenant_id="acme",
            scope="run.create",
            request_hash="hash",
            run_id=run.run_id,
        )
        self.assertTrue(await self.storage.create_idempotency_record(record))
        self.assertFalse(await self.storage.create_idempotency_record(record))
        loaded_record = await self.storage.get_idempotency_record(
            "acme", "run.create", "pg-key"
        )
        self.assertIsNotNone(loaded_record)
        self.assertEqual(loaded_record.run_id, run.run_id)
        await self.storage.delete_idempotency_record("acme", "run.create", "pg-key")
        self.assertIsNone(
            await self.storage.get_idempotency_record("acme", "run.create", "pg-key")
        )

        pending = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.PENDING)
        )
        claimed = await self.storage.claim_pending_run("worker-a", 30)
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed.run_id, pending.run_id)
        self.assertEqual(claimed.lease_owner, "worker-a")
        self.assertIsNotNone(claimed.lease_token)
        self.assertTrue(
            await self.storage.renew_run_lease(
                pending.run_id, "worker-a", claimed.lease_token, 120
            )
        )
        renewed = await self.storage.get_run(pending.run_id)
        self.assertGreater(renewed.lease_expires_at, claimed.lease_expires_at)
        self.assertFalse(
            await self.storage.renew_run_lease(
                pending.run_id, "worker-b", claimed.lease_token, 120
            )
        )
        self.assertIsNone(await self.storage.claim_pending_run("worker-b", 30))
        await self.storage.release_run_lease(
            pending.run_id, "worker-a", claimed.lease_token
        )
        released = await self.storage.get_run(pending.run_id)
        self.assertIsNone(released.lease_owner)
        self.assertIsNone(released.lease_token)

        self.assertTrue(await self.storage.request_run_cancel(run.run_id))
        cancelled_run = await self.storage.get_run(run.run_id)
        self.assertIsNotNone(cancelled_run.cancel_requested)
        self.assertTrue(cancelled_run.cancel_requested)

        approval = ApprovalRequest(
            run_id=run.run_id,
            session_id=session.session_id,
            step=1,
            tool_call_id="call-approval",
            tool_name="danger",
            arguments={"target": "cache"},
            risk_level=RiskLevel.HIGH,
            reason="test cancellation",
        )
        await self.storage.create_approval(approval)
        await self.storage.cancel_pending_approvals(run.run_id)
        cancelled_approval = await self.storage.get_approval(approval.approval_id)
        self.assertIsNotNone(cancelled_approval)
        self.assertEqual(cancelled_approval.status, ApprovalStatus.CANCELLED)


    async def test_vault_key_rotation(self) -> None:
        old = VaultCipher("old-secret", key_id="v1")
        new = VaultCipher(
            "new-secret", key_id="v2", previous_keys={"v1": "old-secret"}
        )
        session = await self.storage.create_session(Session(title="rotate"))
        vault = {
            "forward_map": {"13812345678": "[PHONE_1]"},
            "reverse_map": {},
            "counters": {"PHONE": 1},
        }
        await self.storage.save_session_vault(
            session.session_id, old.encrypt(vault)
        )
        result = await VaultKeyRotation(self.storage, old, new).run()
        self.assertEqual(result.rotated, 1)
        loaded = await self.storage.get_session(session.session_id)
        self.assertEqual(loaded.pii_vault["__key_id__"], "v2")
        self.assertEqual(
            VaultCipher("new-secret", key_id="v2").decrypt(loaded.pii_vault),
            vault,
        )
        rerun = await VaultKeyRotation(self.storage, old, new).run()
        self.assertEqual(rerun.rotated, 0)

    async def test_message_pagination_and_session_delete(self) -> None:
        session = await self.storage.create_session(Session(title="pg-pages"))
        for index in range(15):
            await self.storage.append_message(
                session.session_id,
                Message(role=Role.USER, content=f"m{index}"),
            )
        first, has_more = await self.storage.list_messages_page(
            session.session_id, 10
        )
        self.assertTrue(has_more)
        self.assertEqual([m.content for m in first], [f"m{i}" for i in range(5, 15)])
        self.assertEqual(first[0].seq_no, 6)
        second, has_more = await self.storage.list_messages_page(
            session.session_id, 10, first[0].seq_no
        )
        self.assertFalse(has_more)
        self.assertEqual(len(second), 5)

        self.assertTrue(await self.storage.delete_session(session.session_id))
        self.assertIsNone(await self.storage.get_session(session.session_id))
        self.assertEqual(await self.storage.list_messages(session.session_id), [])

        old = await self.storage.create_session(
            Session(title="old", updated_at=utc_now() - timedelta(days=40))
        )
        cutoff = utc_now() - timedelta(days=30)
        self.assertGreaterEqual(await self.storage.count_sessions_before(cutoff), 1)
        self.assertGreaterEqual(await self.storage.purge_sessions_before(cutoff), 1)
        self.assertIsNone(await self.storage.get_session(old.session_id))


    async def test_maintenance_cleans_records(self) -> None:
        now = utc_now()
        old = now - timedelta(days=3)
        await self.storage.create_idempotency_record(
            IdempotencyRecord(
                idempotency_key="maint-old",
                tenant_id="acme",
                scope="run.create",
                request_hash="h",
                run_id="run-maint",
                created_at=old,
            )
        )
        queued = await self.storage.create_session(Session(title="maint"))
        maint_run = await self.storage.create_run(
            RunState(session_id=queued.session_id, status=RunStatus.RUNNING)
        )
        await self.storage.create_approval(
            ApprovalRequest(
                run_id=maint_run.run_id,
                session_id=queued.session_id,
                step=1,
                tool_call_id="c-maint",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
                expires_at=now - timedelta(seconds=1),
            )
        )
        service = MaintenanceService(
            self.storage,
            interval_seconds=60,
            idempotency_ttl_seconds=86400,
            rate_limit_window_retention_seconds=3600,
            approval_escalation_seconds=0,
        )
        result = await service.run_once()
        self.assertEqual(result["idempotency"], 1)
        self.assertEqual(result["approvals"], 1)
        self.assertIsNone(
            await self.storage.get_idempotency_record(
                "acme", "run.create", "maint-old"
            )
        )


    async def test_rls_policies_isolate_non_owner_role(self) -> None:
        session_a = await self.storage.create_session(
            Session(tenant_id="tenant-a", title="rls-a")
        )
        session_b = await self.storage.create_session(
            Session(tenant_id="tenant-b", title="rls-b")
        )
        run_a = await self.storage.create_run(
            RunState(session_id=session_a.session_id, status=RunStatus.PENDING)
        )
        await self.storage.create_run(
            RunState(session_id=session_b.session_id, status=RunStatus.PENDING)
        )

        admin = await asyncpg.connect(self.dsn)
        role = f"harness_rls_{uuid.uuid4().hex[:8]}"
        try:
            await admin.execute(f'CREATE ROLE "{role}" NOLOGIN')
            await admin.execute(
                f'GRANT USAGE ON SCHEMA "{self.schema}" TO "{role}"'
            )
            await admin.execute(
                f'GRANT SELECT ON ALL TABLES IN SCHEMA "{self.schema}" TO "{role}"'
            )
            await admin.execute(f'SET ROLE "{role}"')
            await admin.execute(f'SET search_path TO "{self.schema}"')

            await admin.execute("SELECT set_config('app.tenant_id', 'tenant-a', false)")
            self.assertEqual(
                await admin.fetchval("SELECT COUNT(*) FROM harness_sessions"), 1
            )
            self.assertEqual(
                await admin.fetchval("SELECT COUNT(*) FROM harness_runs"), 1
            )
            self.assertEqual(
                await admin.fetchval(
                    "SELECT session_id FROM harness_sessions"
                ),
                session_a.session_id,
            )
            self.assertEqual(
                await admin.fetchval(
                    "SELECT run_id FROM harness_runs"
                ),
                run_a.run_id,
            )

            await admin.execute("SELECT set_config('app.tenant_id', 'tenant-b', false)")
            self.assertEqual(
                await admin.fetchval("SELECT COUNT(*) FROM harness_sessions"), 1
            )
            self.assertEqual(
                await admin.fetchval("SELECT COUNT(*) FROM harness_runs"), 1
            )

            await admin.execute("SELECT set_config('app.tenant_id', 'tenant-missing', false)")
            self.assertEqual(
                await admin.fetchval("SELECT COUNT(*) FROM harness_sessions"), 0
            )
            self.assertEqual(
                await admin.fetchval("SELECT COUNT(*) FROM harness_runs"), 0
            )
        finally:
            try:
                await admin.execute("RESET ROLE")
            except Exception:
                pass
            try:
                await admin.execute(f'DROP ROLE IF EXISTS "{role}"')
            except Exception:
                pass
            await admin.close()

    async def test_agent_spec_catalog_roundtrip(self) -> None:
        record = StoredAgentSpec(
            spec=AgentSpec(
                agent_id="pg-agent",
                version="1",
                system_prompt="Postgres catalog agent.",
                tools=("calculator",),
                required_roles=("ops",),
                model="pg-model",
            ),
            created_by="tester",
        )
        saved = await self.storage.create_agent_spec(record)
        self.assertEqual(saved.status, "active")
        self.assertEqual(saved.created_by, "tester")

        with self.assertRaises(ConflictError):
            await self.storage.create_agent_spec(record)

        active = await self.storage.list_agent_specs()
        self.assertEqual([item.spec.agent_id for item in active], ["pg-agent"])
        self.assertEqual(active[0].spec.model, "pg-model")

        disabled = await self.storage.set_agent_spec_status("pg-agent", "1", "disabled")
        self.assertIsNotNone(disabled)
        self.assertEqual(disabled.status, "disabled")
        self.assertEqual(await self.storage.list_agent_specs(), [])
        self.assertEqual(len(await self.storage.list_agent_specs(include_disabled=True)), 1)

        enabled = await self.storage.set_agent_spec_status("pg-agent", "1", "active")
        self.assertIsNotNone(enabled)
        self.assertIsNone(
            await self.storage.set_agent_spec_status("missing", "1", "active")
        )

    async def test_tenant_agent_grants_roundtrip(self) -> None:
        first = await self.storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="acme", agent_id="ops", versions=("1",))
        )
        await self.storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="acme", agent_id="other", enabled=False)
        )
        await self.storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="globex", agent_id="ops")
        )
        updated = await self.storage.upsert_tenant_agent_grant(
            TenantAgentGrant(tenant_id="acme", agent_id="ops", versions=("1", "2"))
        )
        self.assertEqual(updated.created_at, first.created_at)
        self.assertEqual(updated.versions, ("1", "2"))

        grants = await self.storage.list_tenant_agent_grants("acme")
        self.assertEqual([grant.agent_id for grant in grants], ["ops", "other"])
        self.assertTrue(grants[0].enabled)
        self.assertFalse(grants[1].enabled)

        self.assertEqual(
            await self.storage.delete_tenant_agent_grants("acme", "ops"), 1
        )
        self.assertEqual(
            [grant.agent_id for grant in await self.storage.list_tenant_agent_grants("acme")],
            ["other"],
        )
        self.assertEqual(await self.storage.delete_tenant_agent_grants("acme"), 1)
        self.assertEqual(await self.storage.list_tenant_agent_grants("acme"), [])

    async def test_agent_spec_session_snapshot_roundtrip(self) -> None:
        snapshot = {
            "spec": {"agent_id": "ops-copilot", "version": "2"},
            "resolved": {
                "allowed_tools": ["calculator"],
                "model": "spec-model",
                "limits": {"max_steps": 3},
            },
        }
        session = await self.storage.create_session(
            Session(
                title="agent-spec",
                agent_id="ops-copilot",
                agent_version="2",
                agent_spec=snapshot,
                agent_spec_hash="a" * 64,
            )
        )
        loaded = await self.storage.get_session(session.session_id)
        self.assertEqual(loaded.agent_id, "ops-copilot")
        self.assertEqual(loaded.agent_version, "2")
        self.assertEqual(loaded.agent_spec, snapshot)
        self.assertEqual(loaded.agent_spec_hash, "a" * 64)

        listed = await self.storage.list_sessions(tenant_id="default")
        self.assertEqual(listed[0].agent_spec["resolved"]["model"], "spec-model")

        run = await self.storage.create_run(
            RunState(
                session_id=session.session_id,
                status=RunStatus.PENDING,
                model="spec-model",
                temperature=0.7,
                budget={"max_steps": 3},
            )
        )
        loaded_run = await self.storage.get_run(run.run_id)
        self.assertAlmostEqual(loaded_run.temperature, 0.7)
        self.assertEqual(loaded_run.budget, {"max_steps": 3})

    async def test_storage_reads_are_tenant_scoped(self) -> None:
        session_a = await self.storage.create_session(
            Session(tenant_id="tenant-a", title="scoped-a")
        )
        await self.storage.create_session(
            Session(tenant_id="tenant-b", title="scoped-b")
        )
        run_a = await self.storage.create_run(
            RunState(session_id=session_a.session_id, status=RunStatus.PENDING)
        )
        approval = await self.storage.create_approval(
            ApprovalRequest(
                run_id=run_a.run_id,
                session_id=session_a.session_id,
                step=1,
                tool_call_id="call-a",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
            )
        )
        self.assertIsNotNone(
            await self.storage.get_session(session_a.session_id, tenant_id="tenant-a")
        )
        self.assertIsNone(
            await self.storage.get_session(session_a.session_id, tenant_id="tenant-b")
        )
        self.assertIsNotNone(
            await self.storage.get_run(run_a.run_id, tenant_id="tenant-a")
        )
        self.assertIsNone(
            await self.storage.get_run(run_a.run_id, tenant_id="tenant-b")
        )
        self.assertIsNotNone(
            await self.storage.get_approval(approval.approval_id, tenant_id="tenant-a")
        )
        self.assertIsNone(
            await self.storage.get_approval(approval.approval_id, tenant_id="tenant-b")
        )
        self.assertEqual(
            await self.storage.list_approvals(tenant_id="tenant-b"), []
        )
        tenant_approvals = await self.storage.list_approvals(tenant_id="tenant-a")
        self.assertEqual(
            tenant_approvals[0].approval_id,
            approval.approval_id,
        )
        self.assertEqual(
            await self.storage.list_messages_page(
                session_a.session_id, 50, tenant_id="tenant-b"
            ),
            ([], False),
        )


    async def test_lease_fencing_and_run_context(self) -> None:
        session = await self.storage.create_session(Session(title="pg-fencing"))
        for run_id in ("run-1", "run-2"):
            await self.storage.create_run(
                RunState(
                    run_id=run_id,
                    session_id=session.session_id,
                    status=RunStatus.COMPLETED,
                )
            )
        await self.storage.append_message(
            session.session_id,
            Message(role=Role.USER, content="first"),
            run_id="run-1",
        )
        await self.storage.append_message(
            session.session_id,
            Message(role=Role.ASSISTANT, content="a1"),
            run_id="run-1",
        )
        await self.storage.append_message(
            session.session_id,
            Message(role=Role.USER, content="second"),
            run_id="run-2",
        )
        await self.storage.append_message(
            session.session_id,
            Message(role=Role.ASSISTANT, content="a2"),
            run_id="run-2",
        )

        input_message = await self.storage.get_run_input_message(
            session.session_id, "run-2"
        )
        self.assertEqual(input_message.content, "second")
        context = await self.storage.list_run_context_messages(
            session.session_id, "run-1"
        )
        self.assertEqual([m.content for m in context], ["first", "a1"])
        tagged = await self.storage.list_messages(session.session_id)
        self.assertEqual(tagged[0].run_id, "run-1")
        page, _ = await self.storage.list_messages_page(session.session_id, 10)
        self.assertEqual(page[0].run_id, "run-1")

        run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.PENDING)
        )
        stale = await self.storage.claim_pending_run("worker-a", 30)
        self.assertIsNotNone(stale)
        self.assertIsNotNone(stale.lease_token)

        # Simulate a lease that expired and was reclaimed by another worker.
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE harness_runs SET lease_expires_at = NOW() - INTERVAL '1 second' "
                "WHERE run_id = $1",
                run.run_id,
            )
        fresh = await self.storage.claim_pending_run("worker-b", 30)
        self.assertIsNotNone(fresh)
        self.assertNotEqual(stale.lease_token, fresh.lease_token)

        stale.current_step = 99
        with self.assertRaises(ConcurrencyConflictError):
            await self.storage.update_run(stale)

        fresh.current_step = 2
        await self.storage.update_run(fresh)
        await self.storage.release_run_lease(run.run_id, "worker-a", stale.lease_token)
        loaded = await self.storage.get_run(run.run_id)
        self.assertEqual(loaded.lease_owner, "worker-b")
        self.assertEqual(loaded.lease_token, fresh.lease_token)
        self.assertEqual(loaded.current_step, 2)

        await self.storage.release_run_lease(run.run_id, "worker-b", fresh.lease_token)
        released = await self.storage.get_run(run.run_id)
        self.assertIsNone(released.lease_owner)
        self.assertIsNone(released.lease_token)

    async def test_session_single_active_run_guard(self) -> None:
        session = await self.storage.create_session(Session(title="single-active"))

        async def create() -> RunState:
            return await self.storage.create_run(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                single_active=True,
            )

        results = await asyncio.gather(
            create(), create(), create(), return_exceptions=True
        )
        winners = [item for item in results if isinstance(item, RunState)]
        conflicts = [
            item for item in results if isinstance(item, ConcurrencyConflictError)
        ]
        self.assertEqual(len(winners), 1, results)
        self.assertEqual(len(conflicts), 2, results)

        winner = winners[0]
        winner.status = RunStatus.COMPLETED
        await self.storage.update_run(winner)

        next_run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.PENDING),
            single_active=True,
        )
        self.assertNotEqual(winner.run_id, next_run.run_id)

    async def test_expired_approval_fails_waiting_run(self) -> None:
        session = await self.storage.create_session(Session(title="expiry"))
        run = await self.storage.create_run(
            RunState(
                session_id=session.session_id,
                status=RunStatus.WAITING_APPROVAL,
                pending_tool_calls=[
                    ToolCall(
                        id="expired-call", name="danger", arguments={}
                    )
                ],
            )
        )
        now = utc_now()
        await self.storage.create_approval(
            ApprovalRequest(
                run_id=run.run_id,
                session_id=session.session_id,
                step=1,
                tool_call_id="expired-call",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
                expires_at=now - timedelta(seconds=1),
            )
        )
        expired = await self.storage.expire_pending_approvals(now, 0)
        self.assertEqual(expired, 1)
        loaded = await self.storage.get_run(run.run_id)
        self.assertEqual(loaded.status, RunStatus.FAILED)
        self.assertEqual(loaded.error_code, "APPROVAL_EXPIRED")
        self.assertIsNotNone(loaded.completed_at)
        messages = await self.storage.list_messages(session.session_id)
        replies = [m for m in messages if m.role.value == "tool"]
        self.assertEqual([m.tool_call_id for m in replies], ["expired-call"])
        self.assertTrue(replies[0].metadata.get("approval_expired"))

    async def test_decide_approval_works_with_single_connection_pool(self) -> None:
        session = await self.storage.create_session(Session(title="single-pool"))
        run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.WAITING_APPROVAL)
        )
        approval = await self.storage.create_approval(
            ApprovalRequest(
                run_id=run.run_id,
                session_id=session.session_id,
                step=1,
                tool_call_id="single-call",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
            )
        )
        single_pool = await asyncpg.create_pool(
            self.dsn,
            min_size=1,
            max_size=1,
            server_settings={"search_path": f'"{self.schema}"'},
        )
        single_storage = PostgresStorage(self.dsn, pool=single_pool)
        try:
            decided = await asyncio.wait_for(
                single_storage.decide_approval(
                    approval.approval_id,
                    ApprovalDecision(approved=True, reviewer="bob"),
                ),
                timeout=2.0,
            )
            self.assertEqual(decided.status.value, "approved")
        finally:
            await single_pool.close()

    async def test_stale_update_does_not_clear_cancel_flag(self) -> None:
        session = await self.storage.create_session(Session(title="cancel-sticky"))
        run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        stale = await self.storage.get_run(run.run_id)
        self.assertTrue(await self.storage.request_run_cancel(run.run_id))
        stale.current_step = 7
        stale.cancel_requested = False
        await self.storage.update_run(stale)
        loaded = await self.storage.get_run(run.run_id)
        self.assertTrue(loaded.cancel_requested)
        self.assertEqual(loaded.current_step, 7)

    async def test_fail_stale_unleased_run(self) -> None:
        session = await self.storage.create_session(Session(title="stale-pg"))
        run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.RUNNING)
        )
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE harness_runs SET updated_at = NOW() - INTERVAL '10 minutes' "
                "WHERE run_id = $1",
                run.run_id,
            )
        reaped = await self.storage.fail_stale_runs(
            utc_now() - timedelta(seconds=60)
        )
        self.assertEqual(reaped, 1)
        loaded = await self.storage.get_run(run.run_id)
        self.assertEqual(loaded.status, RunStatus.FAILED)
        self.assertEqual(loaded.error_code, "RUN_ORPHANED")

    async def test_tenant_scoped_purge(self) -> None:
        old = utc_now() - timedelta(days=2)
        for tenant, key in (("acme", "acme-old"), ("other", "other-old")):
            await self.storage.create_idempotency_record(
                IdempotencyRecord(
                    idempotency_key=key,
                    tenant_id=tenant,
                    scope="run.create",
                    request_hash="hash",
                    run_id=f"run-{key}",
                    created_at=old,
                )
            )
            await self.storage.increment_rate_limit(tenant, old)

        idempotency_removed = await self.storage.purge_idempotency_before(
            old + timedelta(seconds=1), "acme"
        )
        windows_removed = await self.storage.purge_rate_limit_windows_before(
            old + timedelta(seconds=1), "acme"
        )
        self.assertEqual(idempotency_removed, 1)
        self.assertEqual(windows_removed, 1)
        self.assertIsNone(
            await self.storage.get_idempotency_record("acme", "run.create", "acme-old")
        )
        self.assertIsNotNone(
            await self.storage.get_idempotency_record(
                "other", "run.create", "other-old"
            )
        )
        async with self.pool.acquire() as conn:
            other_window = await conn.fetchval(
                "SELECT COUNT(*) FROM harness_rate_limit_windows "
                "WHERE tenant_id = 'other' AND window_start = $1",
                old,
            )
        self.assertEqual(other_window, 1)

    async def test_run_tool_roles_roundtrip(self) -> None:
        session = await self.storage.create_session(Session(title="roles"))
        run = await self.storage.create_run(
            RunState(
                session_id=session.session_id,
                status=RunStatus.PENDING,
                tool_roles=("ops", "user"),
            )
        )
        loaded = await self.storage.get_run(run.run_id)
        self.assertEqual(loaded.tool_roles, ("ops", "user"))

    async def test_create_run_with_input_is_atomic(self) -> None:
        session = await self.storage.create_session(Session(title="atomic-pg"))
        run = RunState(
            session_id=session.session_id,
            status=RunStatus.PENDING,
            requester_subject="key:test-key",
        )
        vault = {"forward_map": {"13812345678": "[PHONE_1]"}}
        await self.storage.create_run_with_input(
            run,
            Message(role=Role.USER, content="[PHONE_1]"),
            vault,
            single_active=True,
        )
        messages = await self.storage.list_messages(session.session_id)
        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0].run_id, run.run_id)
        self.assertEqual(
            (await self.storage.get_run(run.run_id)).requester_subject,
            "key:test-key",
        )
        self.assertEqual(
            (await self.storage.get_session(session.session_id)).pii_vault, vault
        )
        with self.assertRaises(ConcurrencyConflictError):
            await self.storage.create_run_with_input(
                RunState(session_id=session.session_id, status=RunStatus.PENDING),
                Message(role=Role.USER, content="second"),
                None,
                single_active=True,
            )

    async def test_run_event_roundtrip_and_tenant_filter(self) -> None:
        session = await self.storage.create_session(
            Session(tenant_id="tenant-a", title="events-pg")
        )
        run = await self.storage.create_run(
            RunState(session_id=session.session_id, status=RunStatus.COMPLETED)
        )
        first = await self.storage.append_run_event(
            StreamEvent(event="run.started", run_id=run.run_id, step=0, data={"a": 1})
        )
        second = await self.storage.append_run_event(
            StreamEvent(event="run.completed", run_id=run.run_id, step=1, data={"b": 2})
        )
        self.assertEqual((first.seq, second.seq), (1, 2))
        events = await self.storage.list_run_events(
            run.run_id, tenant_id="tenant-a"
        )
        self.assertEqual([item.event for item in events], ["run.started", "run.completed"])
        self.assertEqual(
            await self.storage.list_run_events(run.run_id, tenant_id="tenant-b"), []
        )
        self.assertEqual(
            [item.seq for item in await self.storage.list_run_events(
                run.run_id, after_seq=1
            )],
            [2],
        )

    async def test_app_role_with_tenant_context(self) -> None:
        await self.pool.execute(
            "INSERT INTO harness_agent_specs (agent_id, version, spec) "
            "VALUES ('global-catalog', '1', '{}'::jsonb)"
        )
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
        app_storage = PostgresStorage(self.dsn, pool=self.pool, app_pool=app_pool)
        try:
            async with app_pool.acquire() as conn:
                self.assertEqual(
                    await conn.fetchval("SELECT COUNT(*) FROM harness_agent_specs"),
                    1,
                )
                with self.assertRaises(asyncpg.InsufficientPrivilegeError):
                    await conn.execute(
                        "UPDATE harness_agent_specs SET status = 'disabled' "
                        "WHERE agent_id = 'global-catalog'"
                    )
                with self.assertRaises(asyncpg.InsufficientPrivilegeError):
                    await conn.execute(
                        "SELECT COUNT(*) FROM harness_schema_migrations"
                    )
            # A table created after rls-setup must not inherit DML grants.
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "CREATE TABLE harness_future_table (id INTEGER PRIMARY KEY)"
                )
            async with app_pool.acquire() as conn:
                with self.assertRaises(asyncpg.InsufficientPrivilegeError):
                    await conn.execute(
                        "INSERT INTO harness_future_table (id) VALUES (1)"
                    )
            with tenant_context("tenant-a"):
                created = await app_storage.create_session(
                    Session(tenant_id="tenant-a", title="app-a")
                )
                app_run = await app_storage.create_run_with_input(
                    RunState(
                        session_id=created.session_id,
                        status=RunStatus.PENDING,
                    ),
                    Message(role=Role.USER, content="[PHONE_1]"),
                    {"forward_map": {"13812345678": "[PHONE_1]"}},
                    single_active=True,
                )
                app_messages = await app_storage.list_messages(
                    created.session_id
                )
                self.assertEqual(len(app_messages), 1)
                self.assertEqual(app_messages[0].run_id, app_run.run_id)
                self.assertEqual(
                    (await app_storage.get_session(created.session_id)).pii_vault,
                    {"forward_map": {"13812345678": "[PHONE_1]"}},
                )
                await app_storage.append_run_event(
                    StreamEvent(
                        event="run.started",
                        run_id=app_run.run_id,
                        step=0,
                        data={},
                    )
                )
                self.assertEqual(
                    len(await app_storage.list_run_events(app_run.run_id)),
                    1,
                )
            with tenant_context("tenant-a"):
                self.assertIsNotNone(
                    await app_storage.get_session(created.session_id)
                )
            with tenant_context("tenant-b"):
                self.assertIsNone(
                    await app_storage.get_session(created.session_id)
                )
            self.assertEqual(await app_storage.list_sessions(), [])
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
