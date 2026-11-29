"""可靠性：租约续期、维护清理、审批 Webhook 通知。"""

from __future__ import annotations

import unittest
from datetime import timedelta

import httpx
from pydantic import BaseModel

from agent_harness.core.engine import AgentRuntime
from agent_harness.core.maintenance import MaintenanceService
from agent_harness.core.notifications import WebhookNotifier
from agent_harness.core.types import (
    ApprovalRequest,
    ApprovalStatus,
    IdempotencyRecord,
    RiskLevel,
    RunStatus,
    Session,
    ToolCall,
    utc_now,
)
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.base import ToolContext, tool
from agent_harness.tools.registry import ToolRegistry


class TestLeaseRenewal(unittest.IsolatedAsyncioTestCase):
    async def test_renew_extends_only_owner(self) -> None:
        storage = InMemoryStorage()
        runtime = AgentRuntime(
            provider=MockProvider(), storage=storage, tool_registry=ToolRegistry()
        )
        session = await storage.create_session(Session(title="lease"))
        queued = await runtime.enqueue_run(
            session_id=session.session_id, user_input="x"
        )
        claimed = await storage.claim_pending_run("worker-a", 30)
        self.assertIsNotNone(claimed)
        token = claimed.lease_token
        self.assertIsNotNone(token)
        before = claimed.lease_expires_at

        self.assertTrue(
            await storage.renew_run_lease(queued.run_id, "worker-a", token, 120)
        )
        renewed = await storage.get_run(queued.run_id)
        self.assertGreater(renewed.lease_expires_at, before)
        self.assertFalse(
            await storage.renew_run_lease(queued.run_id, "worker-b", token, 120)
        )
        self.assertFalse(
            await storage.renew_run_lease(queued.run_id, "worker-a", "stale-token", 120)
        )


class TestMaintenance(unittest.IsolatedAsyncioTestCase):
    async def test_run_once_cleans_expired_records_and_approvals(self) -> None:
        storage = InMemoryStorage()
        now = utc_now()
        old = now - timedelta(days=3)
        await storage.create_idempotency_record(
            IdempotencyRecord(
                idempotency_key="old",
                tenant_id="acme",
                scope="run.create",
                request_hash="h",
                run_id="r1",
                created_at=old,
            )
        )
        await storage.create_idempotency_record(
            IdempotencyRecord(
                idempotency_key="new",
                tenant_id="acme",
                scope="run.create",
                request_hash="h",
                run_id="r2",
                created_at=now,
            )
        )
        await storage.increment_rate_limit("acme", old.replace(second=0, microsecond=0))
        await storage.increment_rate_limit("acme", now.replace(second=0, microsecond=0))
        approval = await storage.create_approval(
            ApprovalRequest(
                run_id="r1",
                session_id="s1",
                step=1,
                tool_call_id="c1",
                tool_name="danger",
                arguments={},
                risk_level=RiskLevel.HIGH,
                requester_id="u1",
                expires_at=now - timedelta(seconds=1),
            )
        )

        service = MaintenanceService(
            storage,
            interval_seconds=60,
            idempotency_ttl_seconds=86400,
            rate_limit_window_retention_seconds=3600,
            approval_escalation_seconds=0,
        )
        result = await service.run_once()
        self.assertEqual(result["idempotency"], 1)
        self.assertEqual(result["rate_windows"], 1)
        self.assertEqual(result["approvals"], 1)
        self.assertIsNone(
            await storage.get_idempotency_record("acme", "run.create", "old")
        )
        self.assertIsNotNone(
            await storage.get_idempotency_record("acme", "run.create", "new")
        )
        stored = await storage.get_approval(approval.approval_id)
        self.assertEqual(stored.status, ApprovalStatus.EXPIRED)


class TestApprovalNotifications(unittest.IsolatedAsyncioTestCase):
    async def test_webhook_notifier_payload(self) -> None:
        captured: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200)

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        notifier = WebhookNotifier(
            "https://hooks.example.test/alerts", token="secret", client=client
        )
        self.assertTrue(await notifier.notify("approval.required", {"id": "a1"}))
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0].headers["authorization"], "Bearer secret")
        body = captured[0].read().decode("utf-8")
        self.assertIn("approval.required", body)

    async def test_engine_notifies_on_approval_create_and_decide(self) -> None:
        events: list[tuple[str, dict]] = []

        class FakeNotifier:
            enabled = True

            async def notify(self, event, payload):
                events.append((event, payload))
                return True

        class Args(BaseModel):
            target: str = "x"

        @tool(
            name="danger",
            args_schema=Args,
            risk_level=RiskLevel.HIGH,
            requires_approval=True,
        )
        async def danger(args: Args, ctx: ToolContext) -> str:
            return "executed"

        registry = ToolRegistry()
        registry.register(danger)
        storage = InMemoryStorage()
        provider = MockProvider(
            responses=[
                ModelResponse(
                    tool_calls=[
                        ToolCall(id="c1", name="danger", arguments={"target": "x"})
                    ],
                    finish_reason="tool_calls",
                ),
                ModelResponse(content="done", finish_reason="stop"),
            ]
        )
        runtime = AgentRuntime(
            provider=provider,
            storage=storage,
            tool_registry=registry,
            notifier=FakeNotifier(),
        )
        session = await storage.create_session(
            Session(title="notify", allowed_tools=["danger"])
        )
        paused = await runtime.run_and_return(
            session_id=session.session_id, user_input="go"
        )
        self.assertEqual(paused.status, RunStatus.WAITING_APPROVAL)
        await runtime.flush_notifications()
        self.assertEqual(events[0][0], "approval.required")

        awaited = [e for e in events if e[0] == "approval.decided"]
        self.assertEqual(awaited, [])
        from agent_harness.core.types import ApprovalDecision

        await runtime.resume_run(
            run_id=paused.run_id,
            decision=ApprovalDecision(approved=True, reviewer="bob"),
        )
        await runtime.flush_notifications()
        self.assertIn("approval.decided", [e[0] for e in events])


if __name__ == "__main__":
    unittest.main()
