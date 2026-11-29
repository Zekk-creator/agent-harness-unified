"""Core AgentRuntime execution engine with checkpointing, HITL, budgets, and SSE streaming."""

from __future__ import annotations

import asyncio
import copy
from contextlib import aclosing
from datetime import timedelta
from dataclasses import replace
import hashlib
import json
import logging
import time
from typing import Any, AsyncIterator, NamedTuple

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError
from referencing import Registry
from referencing.exceptions import Unresolvable

from agent_harness.config import RuntimeSettings
from agent_harness.core.context import (
    TOOL_OUTPUT_TRUST_INSTRUCTION,
    ContextManager,
    ContextSnapshot,
    estimate_tokens,
)
from agent_harness.core.errors import (
    AgentSpecError,
    AgentSpecRoleDeniedError,
    ApprovalExpiredError,
    BudgetExceededError,
    ConcurrencyConflictError,
    HarnessError,
    LoopDetectedError,
    NotFoundError,
    RunCancelledError,
)
from agent_harness.core.kms import AwsKMSEnvelopeProvider
from agent_harness.core.metrics import METRICS
from agent_harness.core.notifications import WebhookNotifier
from agent_harness.core.middleware import (
    Middleware,
    MiddlewareContext,
    MiddlewarePipeline,
    PIIRedactionMiddleware,
)
from agent_harness.core.pii import (
    HttpKMSKeyProvider,
    PIIVault,
    PIISanitizer,
    VaultCipher,
)
from agent_harness.core.spec import resolved_agent_from_session
from agent_harness.core.tracing import Tracer
from agent_harness.core.types import (
    ApprovalDecision,
    ApprovalRequest,
    ApprovalStatus,
    Checkpoint,
    Message,
    RiskLevel,
    Role,
    RunState,
    RunStatus,
    Session,
    StreamEvent,
    Usage,
    ToolCall,
    ToolInvocation,
    ToolResult,
    new_id,
    utc_now,
)
from agent_harness.providers.base import ModelChunk, ModelProvider, ModelRequest
from agent_harness.storage.base import StorageBackend
from agent_harness.tools.base import ToolContext
from agent_harness.tools.builtins import create_artifact_tool
from agent_harness.tools.registry import ToolExecutor, ToolRegistry

logger = logging.getLogger("agent_harness.engine")


class StartedRun(NamedTuple):
    """A run created by the admission boundary, ready to be executed in-request."""

    run_state: RunState
    session: Session
    vault: PIIVault


class AgentRuntime:
    """Application-level Agent execution harness."""

    def __init__(
        self,
        *,
        provider: ModelProvider,
        storage: StorageBackend,
        tool_registry: ToolRegistry,
        runtime_settings: RuntimeSettings | None = None,
        middlewares: list[Middleware] | None = None,
        context_manager: ContextManager | None = None,
        pii_sanitizer: PIISanitizer | None = None,
        vault_cipher: VaultCipher | None = None,
        otel_tracer: Any | None = None,
        notifier: WebhookNotifier | None = None,
    ) -> None:
        self.provider = provider
        self.storage = storage
        self.tool_registry = tool_registry
        self.settings = runtime_settings or RuntimeSettings()
        self.pii_sanitizer = pii_sanitizer or PIISanitizer()
        if vault_cipher is not None:
            self.vault_cipher = vault_cipher
        else:
            kms_provider = None
            envelope_provider = None
            if self.settings.kms_provider == "aws":
                if not self.settings.kms_aws_key_id:
                    raise ValueError(
                        "HARNESS_KMS_AWS_KEY_ID is required when "
                        "HARNESS_KMS_PROVIDER=aws"
                    )
                envelope_provider = AwsKMSEnvelopeProvider(
                    self.settings.kms_aws_key_id,
                    region_name=self.settings.kms_aws_region or None,
                )
            elif self.settings.kms_url:
                kms_provider = HttpKMSKeyProvider(
                    self.settings.kms_url,
                    self.settings.kms_token,
                    self.settings.kms_timeout_seconds,
                )
            self.vault_cipher = VaultCipher(
                secret_key=self.settings.secret_key,
                key_id=self.settings.vault_key_id,
                previous_keys=self.settings.previous_secret_keys,
                kms_provider=kms_provider,
                envelope_provider=envelope_provider,
            )
        self.context_manager = context_manager or ContextManager(
            max_context_tokens=self.settings.context_max_tokens,
            tool_output_max_chars=self.settings.tool_output_max_chars,
        )
        self.tool_executor = ToolExecutor(
            self.tool_registry,
            context_manager=self.context_manager,
            pii_sanitizer=self.pii_sanitizer,
            sandbox_enabled=self.settings.docker_tool_sandbox_enabled,
        )
        self.pipeline = MiddlewarePipeline(
            middlewares
            if middlewares is not None
            else (
                [PIIRedactionMiddleware(self.pii_sanitizer)]
                if self.settings.enable_pii_redaction
                else []
            )
        )
        # A caller-provided middleware list must not silently disable PII output
        # sanitization while input is still redacted.
        if self.settings.enable_pii_redaction and not self.pipeline.contains(
            PIIRedactionMiddleware
        ):
            self.pipeline.add(PIIRedactionMiddleware(self.pii_sanitizer))
        self.notifier = notifier
        self._notification_tasks: set[asyncio.Task[Any]] = set()
        self.tracer = Tracer(self.storage, otel_tracer=otel_tracer)
        self.tool_registry.register_system(create_artifact_tool(self.storage))

    async def run(
        self,
        *,
        session_id: str,
        user_input: str,
        model: str | None = None,
        temperature: float | None = None,
        metadata: dict[str, Any] | None = None,
        roles: tuple[str, ...] | None = None,
        requester_subject: str | None = None,
    ) -> RunState:
        """Execute a full agent run synchronously (awaiting completion or HITL pause)."""
        return await self.run_and_return(
            session_id=session_id,
            user_input=user_input,
            model=model,
            temperature=temperature,
            metadata=metadata,
            roles=roles,
            requester_subject=requester_subject,
        )

    async def run_and_return(
        self,
        *,
        session_id: str,
        user_input: str,
        model: str | None = None,
        temperature: float | None = None,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
        roles: tuple[str, ...] | None = None,
        requester_subject: str | None = None,
        tenant_concurrency_limit: int = 0,
    ) -> RunState:
        """Execute a run and directly return the persisted RunState."""
        run_id_holder: list[str] = []
        async for event in self.stream_run(
            session_id=session_id,
            user_input=user_input,
            model=model,
            temperature=temperature,
            metadata=metadata,
            run_id=run_id,
            roles=roles,
            requester_subject=requester_subject,
            tenant_concurrency_limit=tenant_concurrency_limit,
        ):
            if not run_id_holder:
                run_id_holder.append(event.run_id)
        if not run_id_holder:
            raise HarnessError("Run produced no events")
        loaded = await self.storage.get_run(run_id_holder[0])
        if loaded is None:
            raise NotFoundError(f"Run '{run_id_holder[0]}' not found")
        return await self.render_run_state(loaded)

    def validate_input(self, user_input: str) -> None:
        """Validate a new user input before it is persisted or queued.

        Guardrail validation must happen before create_run/append_message: a
        rejected input that was already stored would be replayed on every later
        turn in the same session.
        """
        self.pipeline.validate_input(user_input)

    def check_session_roles(
        self, session: Session, roles: tuple[str, ...] | None = None
    ) -> None:
        effective = tuple(roles) if roles is not None else tuple(session.user_roles)
        self._check_agent_roles(session, effective)

    async def enqueue_run(
        self,
        *,
        session_id: str,
        user_input: str,
        model: str | None = None,
        temperature: float | None = None,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
        roles: tuple[str, ...] | None = None,
        requester_subject: str | None = None,
        tenant_concurrency_limit: int = 0,
    ) -> RunState:
        """把 run 放入 PENDING 队列，由后台 worker 执行。"""
        self.validate_input(user_input)
        session = await self.storage.get_session(session_id)
        if session is None:
            raise NotFoundError(f"Session '{session_id}' not found")
        effective_roles = (
            tuple(roles) if roles is not None else tuple(session.user_roles)
        )
        self._check_agent_roles(session, effective_roles)
        vault, safe_user_input = await self._prepare_user_input(session, user_input)
        run_state = RunState(
            run_id=run_id or new_id("run"),
            session_id=session_id,
            status=RunStatus.PENDING,
            model=self._resolve_model(session, model),
            temperature=self._resolve_temperature(session, temperature),
            input_text=safe_user_input,
            metadata=dict(metadata or {}),
            budget=self._resolve_budget(session),
            tool_roles=effective_roles,
            requester_subject=requester_subject or "",
        )
        encrypted_vault = await self._encrypt_vault(vault)
        return await self.storage.create_run_with_input(
            run_state,
            Message(role=Role.USER, content=safe_user_input),
            encrypted_vault,
            single_active=self.settings.session_single_run,
            tenant_concurrency_limit=tenant_concurrency_limit,
        )

    async def stream_existing_run(
        self, *, run_id: str, temperature: float | None = None,
        worker_lease_token: str | None = None,
    ) -> AsyncIterator[StreamEvent]:
        """执行一个已存在（PENDING/RUNNING）的 run，供后台 worker 调用。"""
        run_state = await self.storage.get_run(run_id)
        if run_state is None:
            raise NotFoundError(f"Run '{run_id}' not found")
        if worker_lease_token is not None and run_state.lease_token != worker_lease_token:
            raise ConcurrencyConflictError("Worker no longer owns this run")
        session = await self.storage.get_session(run_state.session_id)
        if session is None:
            raise NotFoundError(f"Session '{run_state.session_id}' not found")
        if run_state.status in {
            RunStatus.COMPLETED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
            RunStatus.WAITING_APPROVAL,
        }:
            raise HarnessError(
                f"Run '{run_id}' is not executable in status '{run_state.status.value}'",
                code="INVALID_RUN_STATE",
            )
        if run_state.status == RunStatus.PENDING:
            run_state.status = RunStatus.RUNNING
            run_state = await self.storage.update_run(
                run_state, expected_version=run_state.version
            )

        vault = await self._load_vault(session)
        effective_temperature = (
            self._resolve_temperature(session, temperature)
            if temperature is not None
            else (
                run_state.temperature
                if run_state.temperature is not None
                else self._resolve_temperature(session, None)
            )
        )
        yield StreamEvent(
            event="run.started",
            run_id=run_state.run_id,
            step=0,
            data={"session_id": session.session_id, "model": run_state.model},
        )
        async for event in self._execute_loop(
            run_state=run_state,
            session=session,
            vault=vault,
            system_prompt=session.system_prompt,
            temperature=effective_temperature,
            approved_tool_call_ids=set(),
        ):
            yield event

    async def start_run(
        self,
        *,
        session_id: str,
        user_input: str,
        model: str | None = None,
        temperature: float | None = None,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
        roles: tuple[str, ...] | None = None,
        requester_subject: str | None = None,
        tenant_concurrency_limit: int = 0,
    ) -> StartedRun:
        """校验输入并在一个原子写入中创建 RUNNING run（准入边界）。

        调用方若先要返回 HTTP 响应再执行（例如 SSE），必须在这里完成创建：
        配额拒绝要能在发送响应头之前变成 HTTP 错误，而不是断流。
        """
        self.validate_input(user_input)
        session = await self.storage.get_session(session_id)
        if session is None:
            raise NotFoundError(f"Session '{session_id}' not found")

        effective_roles = (
            tuple(roles) if roles is not None else tuple(session.user_roles)
        )
        self._check_agent_roles(session, effective_roles)
        vault, safe_user_input = await self._prepare_user_input(session, user_input)
        run_state = RunState(
            run_id=run_id or new_id("run"),
            session_id=session_id,
            status=RunStatus.RUNNING,
            model=self._resolve_model(session, model),
            temperature=self._resolve_temperature(session, temperature),
            input_text=safe_user_input,
            metadata=dict(metadata or {}),
            budget=self._resolve_budget(session),
            tool_roles=effective_roles,
            requester_subject=requester_subject or "",
        )
        encrypted_vault = await self._encrypt_vault(vault)
        run_state = await self.storage.create_run_with_input(
            run_state,
            Message(role=Role.USER, content=safe_user_input),
            encrypted_vault,
            single_active=self.settings.session_single_run,
            tenant_concurrency_limit=tenant_concurrency_limit,
        )
        return StartedRun(run_state=run_state, session=session, vault=vault)

    async def stream_started_run(
        self, started: StartedRun
    ) -> AsyncIterator[StreamEvent]:
        """执行一个已由 start_run 创建的 run 并流出事件。"""
        run_state = started.run_state
        session = started.session
        effective_temperature = (
            run_state.temperature
            if run_state.temperature is not None
            else self._resolve_temperature(session, None)
        )
        try:
            yield StreamEvent(
                event="run.started",
                run_id=run_state.run_id,
                step=0,
                data={"session_id": session.session_id, "model": run_state.model},
            )

            async for event in self._execute_loop(
                run_state=run_state,
                session=session,
                vault=started.vault,
                system_prompt=session.system_prompt,
                temperature=effective_temperature,
                approved_tool_call_ids=set(),
            ):
                yield event
        finally:
            # Client disconnected or the generator was closed mid-run: a
            # sync/SSE run has no worker lease, so it would otherwise stay
            # RUNNING forever and keep consuming tenant quota.
            await self._abort_orphaned_run(run_state.run_id, "CLIENT_DISCONNECTED")

    async def stream_run(
        self,
        *,
        session_id: str,
        user_input: str,
        model: str | None = None,
        temperature: float | None = None,
        metadata: dict[str, Any] | None = None,
        run_id: str | None = None,
        roles: tuple[str, ...] | None = None,
        requester_subject: str | None = None,
        tenant_concurrency_limit: int = 0,
    ) -> AsyncIterator[StreamEvent]:
        """Start a new run on an existing session and stream lifecycle/token events."""
        started = await self.start_run(
            session_id=session_id,
            user_input=user_input,
            model=model,
            temperature=temperature,
            metadata=metadata,
            run_id=run_id,
            roles=roles,
            requester_subject=requester_subject,
            tenant_concurrency_limit=tenant_concurrency_limit,
        )
        # Closing the returned generator must close the executor too, otherwise
        # an early disconnect leaves the run RUNNING until stale-run cleanup.
        async with aclosing(self.stream_started_run(started)) as events:
            async for event in events:
                yield event

    async def resume_run(
        self,
        *,
        run_id: str,
        approval_id: str | None = None,
        decision: ApprovalDecision | None = None,
        temperature: float | None = None,
    ) -> RunState:
        """Resume a paused run (e.g., after HITL approval decision) and return final RunState."""
        async for _ in self.stream_resume_run(
            run_id=run_id,
            approval_id=approval_id,
            decision=decision,
            temperature=temperature,
        ):
            pass
        loaded = await self.storage.get_run(run_id)
        if loaded is None:
            raise NotFoundError(f"Run '{run_id}' not found")
        return await self.render_run_state(loaded)

    async def stream_resume_run(
        self,
        *,
        run_id: str,
        approval_id: str | None = None,
        decision: ApprovalDecision | None = None,
        temperature: float | None = None,
        worker_lease_token: str | None = None,
    ) -> AsyncIterator[StreamEvent]:
        """Resume a WAITING_APPROVAL run from its persisted checkpoint."""
        run_state = await self.storage.get_run(run_id)
        if run_state is None:
            raise NotFoundError(f"Run '{run_id}' not found")
        session = await self.storage.get_session(run_state.session_id)
        if session is None:
            raise NotFoundError(f"Session '{run_state.session_id}' not found")
        vault = await self._load_vault(session)

        if run_state.status == RunStatus.CANCELLED or (
            run_state.cancel_requested and worker_lease_token is None
        ):
            raise HarnessError(
                f"Run '{run_id}' has been cancelled",
                code="RUN_CANCELLED",
            )
        target_approval_id = approval_id or run_state.pending_approval_id
        approval = None
        if target_approval_id:
            approval = await self.storage.get_approval(
                target_approval_id, tenant_id=session.tenant_id
            )
            if approval is None:
                raise NotFoundError(f"Approval '{target_approval_id}' not found")
            if approval.run_id != run_id or approval.session_id != run_state.session_id:
                # An approval id from another run/session must never decide this run.
                raise NotFoundError(
                    f"Approval '{target_approval_id}' not found for run '{run_id}'"
                )
            # Expiry must be reported even if maintenance already moved the run
            # out of WAITING_APPROVAL (otherwise resume would return a confusing
            # INVALID_RUN_STATE instead of APPROVAL_EXPIRED).
            if approval.status == ApprovalStatus.EXPIRED:
                raise ApprovalExpiredError(
                    f"Approval '{target_approval_id}' has expired"
                )
            if approval.status == ApprovalStatus.CANCELLED:
                raise HarnessError(
                    f"Approval '{target_approval_id}' has been cancelled",
                    code="APPROVAL_CANCELLED",
                )

        if run_state.status != RunStatus.WAITING_APPROVAL:
            raise HarnessError(
                f"Run '{run_id}' is in status '{run_state.status.value}' and cannot be resumed",
                code="INVALID_RUN_STATE",
            )
        if approval is None:
            raise HarnessError(
                f"Run '{run_id}' has no pending approval_id",
                code="INVALID_RUN_STATE",
            )

        if target_approval_id != run_state.pending_approval_id:
            raise ConcurrencyConflictError("Approval is no longer the run's current decision")
        if run_state.resume_in_worker:
            if worker_lease_token is None or run_state.lease_token != worker_lease_token:
                raise ConcurrencyConflictError(
                    "Run is queued for approval resume by a worker", code="RUN_BUSY"
                )
        elif worker_lease_token is not None:
            raise ConcurrencyConflictError("Worker no longer owns this approval resume")

        if approval.status == ApprovalStatus.PENDING:
            if decision is None:
                raise HarnessError(
                    f"Approval '{target_approval_id}' is still pending and no decision was supplied",
                    code="APPROVAL_PENDING",
                )
            approval = await self.storage.decide_approval(target_approval_id, decision)
            self._notify("approval.decided", approval.to_dict())

        execution_token = None
        renew_task = None
        if worker_lease_token is None:
            run_state, execution_token = await self._acquire_execution_lock(run_state)
            renew_task = asyncio.create_task(
                self._renew_execution_lock(run_state.run_id, execution_token)
            )

        try:
            approved_ids: set[str] = set()
            pending_calls = list(run_state.pending_tool_calls)

            if approval.status == ApprovalStatus.APPROVED:
                approved_ids.add(
                    self._approval_binding(
                        ToolCall(
                            id=approval.tool_call_id,
                            name=approval.tool_name,
                            arguments=approval.arguments,
                        )
                    )
                )
            elif approval.status == ApprovalStatus.REJECTED:
                # 注入驳回消息并把该调用移出待执行队列；重试时按 tool_call_id 去重
                existing_messages = await self.storage.list_run_context_messages(
                    run_state.session_id, run_state.run_id
                )
                already_notified = any(
                    msg.role == Role.TOOL
                    and msg.tool_call_id == approval.tool_call_id
                    and msg.run_id == run_state.run_id
                    and msg.metadata.get("approval_id") == approval.approval_id
                    for msg in existing_messages
                )
                if not already_notified:
                    rejection_msg = Message(
                        role=Role.TOOL,
                        name=approval.tool_name,
                        tool_call_id=approval.tool_call_id,
                        content=(
                            f"Tool call '{approval.tool_name}' was REJECTED by reviewer "
                            f"'{approval.reviewer or 'operator'}'. Reason: {approval.review_comment or 'Not approved'}."
                        ),
                        metadata={
                            "approval_id": approval.approval_id,
                            "approved": False,
                            "step": approval.step,
                        },
                    )
                    await self.storage.append_message(
                        run_state.session_id, rejection_msg, run_id=run_state.run_id
                    )
                pending_calls = [tc for tc in pending_calls if tc.id != approval.tool_call_id]

            run_state.pending_tool_calls = pending_calls

            yield StreamEvent(
                event="run.resumed",
                run_id=run_state.run_id,
                step=run_state.current_step,
                data={
                    "approval_id": approval.approval_id,
                    "approval_status": approval.status.value,
                },
            )

            async for event in self._execute_loop(
                run_state=run_state,
                session=session,
                vault=vault,
                system_prompt=session.system_prompt,
                temperature=(
                    self._resolve_temperature(session, temperature)
                    if temperature is not None
                    else (
                        run_state.temperature
                        if run_state.temperature is not None
                        else self._resolve_temperature(session, None)
                    )
                ),
                approved_tool_call_ids=approved_ids,
            ):
                yield event
        finally:
            if renew_task is not None and execution_token is not None:
                renew_task.cancel()
                try:
                    await renew_task
                except asyncio.CancelledError:
                    pass
                await self._release_execution_lock(run_state.run_id, execution_token)

    async def _renew_execution_lock(self, run_id: str, token: str) -> None:
        stale_after = max(300.0, self.settings.run_timeout_seconds * 2.0)
        interval = max(5.0, min(60.0, stale_after / 3.0))
        while True:
            await asyncio.sleep(interval)
            try:
                renewed = await self.storage.renew_execution_lock(run_id, token)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "failed to renew execution lock for run %s", run_id, exc_info=True
                )
                return
            if not renewed:
                return

    async def _build_context_with_summary(
        self,
        *,
        session: Session,
        run_state: RunState,
        system_prompt: str,
        history: list[Message],
        vault: PIIVault,
        deadline: float,
    ) -> ContextSnapshot:
        compacted_ids = set(session.metadata.get("compacted_message_ids", []))
        summary = str(session.metadata.get("compacted_summary", "") or "")
        active = [msg for msg in history if msg.message_id not in compacted_ids]
        extra_instructions = summary or None
        if self.settings.wrap_tool_output:
            extra_instructions = (
                f"{summary}\n\n{TOOL_OUTPUT_TRUST_INSTRUCTION}".strip()
                if summary
                else TOOL_OUTPUT_TRUST_INSTRUCTION
            )
        snapshot = self.context_manager.build_context(
            system_prompt=system_prompt,
            history=active,
            extra_instructions=extra_instructions,
        )
        if not snapshot.dropped_messages or not self.settings.enable_summary_compaction:
            return snapshot

        dropped_text = "\n".join(
            f"{msg.role.value}: {(msg.content or '')[:400]}"
            for msg in snapshot.dropped_messages
        )
        prompt = (
            "请把【已有摘要】与【新增历史对话】合并成一段不超过 200 字的事实摘要，"
            "保留关键实体、结论与用户诉求，不要编造。\n\n"
            f"【已有摘要】{summary or '无'}\n\n【新增历史对话】\n{dropped_text}"
        )
        _, max_total_tokens, _ = self._resolved_budgets(run_state)
        summary_budget = min(
            self.settings.max_output_tokens, max_total_tokens - run_state.usage.total_tokens
        )
        if summary_budget <= 0:
            self._check_token_budget(run_state)
            return snapshot
        timeout = asyncio.timeout_at(deadline)
        try:
            async with timeout:
                summary_resp = await self.provider.generate(
                    ModelRequest(
                        messages=[Message(role=Role.USER, content=prompt)],
                        tools=[],
                        model=run_state.model,
                        max_tokens=summary_budget,
                    )
                )
        except Exception as exc:
            if timeout.expired():
                raise BudgetExceededError("Run timed out while summarizing context") from exc
            logger.warning("摘要压缩失败，降级为确定性裁剪", exc_info=True)
            return snapshot

        if summary_resp.usage.total_tokens > 0:
            run_state.usage.add(summary_resp.usage)
        else:
            estimated = Usage(
                prompt_tokens=estimate_tokens(prompt),
                completion_tokens=estimate_tokens(summary_resp.content or ""),
            )
            estimated.total_tokens = estimated.prompt_tokens + estimated.completion_tokens
            run_state.usage.add(estimated)
        if summary_resp.finish_reason != "stop":
            return snapshot
        cleaned = self.pii_sanitizer.sanitize_text(summary_resp.content or "", vault).strip()
        if cleaned:
            summary = cleaned
            compacted_ids.update(msg.message_id for msg in snapshot.dropped_messages)
            session.metadata["compacted_summary"] = summary
            session.metadata["compacted_message_ids"] = sorted(compacted_ids)
            try:
                await self.storage.save_session_metadata(session.session_id, session.metadata)
            except Exception:
                logger.warning("会话摘要落盘失败", exc_info=True)

        active = [msg for msg in history if msg.message_id not in compacted_ids]
        extra_instructions = summary or None
        if self.settings.wrap_tool_output:
            extra_instructions = (
                f"{summary}\n\n{TOOL_OUTPUT_TRUST_INSTRUCTION}".strip()
                if summary
                else TOOL_OUTPUT_TRUST_INSTRUCTION
            )
        return self.context_manager.build_context(
            system_prompt=system_prompt,
            history=active,
            extra_instructions=extra_instructions,
        )

    async def _abort_orphaned_run(self, run_id: str, reason: str) -> None:
        """Best-effort terminal cleanup for a sync/SSE run with no lease."""
        try:
            loaded = await self.storage.get_run(run_id)
            if loaded is None or loaded.status not in {
                RunStatus.PENDING,
                RunStatus.RUNNING,
            }:
                return
            loaded.status = RunStatus.FAILED
            loaded.error_code = "RUN_ABORTED"
            loaded.error_message = reason
            loaded.completed_at = utc_now()
            loaded.updated_at = loaded.completed_at
            try:
                loaded = await self.storage.update_run(
                    loaded, expected_version=loaded.version
                )
            except ConcurrencyConflictError:
                # Another actor already finalized it; nothing to do.
                return
            session = await self.storage.get_session(loaded.session_id)
            if session is not None:
                await self._record_tenant_usage(session, loaded)
            await self._save_checkpoint(loaded)
        except Exception:
            logger.warning("failed to abort orphaned run %s", run_id, exc_info=True)

    async def _acquire_execution_lock(self, run_state: RunState) -> tuple[RunState, str]:
        """Acquire a per-run resume lease using the optimistic version field.

        A process crash leaves the token behind; it can be taken over after
        2x run timeout. A concurrent resume sees a fresh token and gets RUN_BUSY.
        """
        now = utc_now()
        stale_after = max(300.0, self.settings.run_timeout_seconds * 2.0)
        if run_state.execution_token:
            started = run_state.execution_started_at
            if started is not None and (now - started).total_seconds() <= stale_after:
                raise ConcurrencyConflictError(
                    f"Run '{run_state.run_id}' is already being resumed",
                    code="RUN_BUSY",
                )
        token = new_id("exec")
        run_state.execution_token = token
        run_state.execution_started_at = now
        try:
            updated = await self.storage.update_run(
                run_state, expected_version=run_state.version
            )
        except ConcurrencyConflictError as exc:
            raise ConcurrencyConflictError(
                f"Run '{run_state.run_id}' is already being resumed",
                code="RUN_BUSY",
            ) from exc
        return updated, token

    async def _release_execution_lock(self, run_id: str, token: str) -> None:
        try:
            loaded = await self.storage.get_run(run_id)
            if loaded is None or loaded.execution_token != token:
                return
            loaded.execution_token = None
            loaded.execution_started_at = None
            await self.storage.update_run(loaded, expected_version=loaded.version)
        except Exception:
            # A stale token is recoverable after the timeout; never mask the
            # run's terminal event because lock cleanup failed.
            logger.warning("failed to release execution lock for run %s", run_id, exc_info=True)

    async def _execute_loop(
        self,
        *,
        run_state: RunState,
        session: Session,
        vault: PIIVault,
        system_prompt: str,
        temperature: float,
        approved_tool_call_ids: set[str],
    ) -> AsyncIterator[StreamEvent]:
        trace_id = run_state.metadata.setdefault("trace_id", self.tracer.new_trace_id())
        _, max_total_tokens, timeout_seconds = self._resolved_budgets(run_state)
        loop_now = asyncio.get_running_loop().time()
        started_at = utc_now().timestamp()
        if run_state.execution_deadline_at is None:
            remaining = run_state.execution_time_remaining
            duration = min(remaining, timeout_seconds) if remaining is not None else timeout_seconds
            run_state.execution_deadline_at = started_at + duration
            run_state.execution_time_remaining = None
            run_state = await self.storage.update_run(run_state, expected_version=run_state.version)
        deadline = loop_now + min(
            timeout_seconds, run_state.execution_deadline_at - started_at
        )
        if (
            not run_state.pending_tool_calls
            and run_state.status == RunStatus.RUNNING
        ):
            recovered = await self._recover_pending_tool_calls(
                run_state.session_id, run_state.run_id
            )
            if recovered:
                run_state.pending_tool_calls = recovered
                run_state = await self.storage.update_run(
                    run_state, expected_version=run_state.version
                )
                logger.info(
                    "recovered %d pending tool calls for run %s",
                    len(recovered),
                    run_state.run_id,
                )
        tool_roles = (
            run_state.tool_roles
            if run_state.tool_roles is not None
            else session.user_roles
        )
        self._check_agent_roles(session, tool_roles)
        tool_context = ToolContext(
            session_id=run_state.session_id,
            run_id=run_state.run_id,
            tenant_id=session.tenant_id,
            user_id=session.user_id,
            roles=tuple(tool_roles),
            pii_vault=vault,
        )

        try:
            async with self.tracer.span(
                trace_id=trace_id,
                run_id=run_state.run_id,
                name="agent.run",
                kind="run",
                attributes={"session_id": run_state.session_id, "model": run_state.model},
            ) as run_span:
                # 1. If resuming with remaining pending tool calls, execute them first
                if run_state.pending_tool_calls:
                    paused, events = await self._execute_tool_batch(
                        run_state=run_state,
                        tool_calls=list(run_state.pending_tool_calls),
                        trace_id=trace_id,
                        parent_span_id=run_span.span_id,
                        approved_tool_call_ids=approved_tool_call_ids,
                        tool_context=tool_context,
                        allowed_tools=session.allowed_tools,
                        deadline=deadline,
                    )
                    for ev in events:
                        yield ev
                    if paused:
                        return
                    # pending 批次已执行完，这里才是安全的状态切换点
                    run_state.status = RunStatus.RUNNING
                    run_state.pending_approval_id = None
                    run_state.resume_in_worker = False
                    run_state = await self.storage.update_run(
                        run_state, expected_version=run_state.version
                    )
                    await self._save_checkpoint(run_state)
                elif run_state.status != RunStatus.RUNNING:
                    # 例如驳回后没有剩余待执行调用：切回 RUNNING 再进入主循环
                    run_state.status = RunStatus.RUNNING
                    run_state.pending_approval_id = None
                    run_state.resume_in_worker = False
                    run_state = await self.storage.update_run(
                        run_state, expected_version=run_state.version
                    )
                    await self._save_checkpoint(run_state)

                # 2. Main ReAct / Tool-Use Loop
                while True:
                    if run_state.status == RunStatus.RUNNING and not await self.storage.touch_run(
                        run_state.run_id
                    ):
                        raise HarnessError(
                            "Run is no longer running (stale or terminal)",
                            code="RUN_ORPHANED",
                        )
                    if await self._is_cancel_requested(run_state):
                        raise RunCancelledError("Run cancelled by operator")
                    self._check_budgets(run_state, deadline)
                    run_state.current_step += 1
                    step = run_state.current_step
                    mw_ctx = MiddlewareContext(run_state=run_state, step=step, pii_vault=vault)

                    # 以本 run 的输入消息为界重建上下文：包含此前历史与本 run
                    # 自己的消息，不吸收输入之后其他 run 的输出，重跑可复现。
                    history = await self.storage.list_run_context_messages(
                        run_state.session_id, run_state.run_id
                    )
                    snapshot = await self._build_context_with_summary(
                        session=session,
                        run_state=run_state,
                        system_prompt=system_prompt,
                        history=history,
                        vault=vault,
                        deadline=deadline,
                    )
                    prompt_messages = await self.pipeline.run_before_model(mw_ctx, snapshot.messages)

                    request_max_tokens = max(
                        1,
                        min(
                            self.settings.max_output_tokens,
                            max_total_tokens - run_state.usage.total_tokens,
                        ),
                    )
                    request = ModelRequest(
                        messages=prompt_messages,
                        tools=self.tool_registry.to_openai_tools(
                            allowed_tools=session.allowed_tools, roles=tool_context.roles
                        ),
                        model=run_state.model,
                        temperature=temperature,
                        max_tokens=request_max_tokens,
                    )

                    yield StreamEvent(
                        event="step.started",
                        run_id=run_state.run_id,
                        step=step,
                        data={
                            "estimated_context_tokens": snapshot.estimated_tokens,
                            "compacted_messages": snapshot.compacted_count,
                        },
                    )

                    content_parts: list[str] = []
                    tool_calls: list[ToolCall] = []
                    finish_reason = None
                    usage_reported = False

                    async with self.tracer.span(
                        trace_id=trace_id,
                        run_id=run_state.run_id,
                        parent_span_id=run_span.span_id,
                        name=f"llm.step.{step}",
                        kind="llm",
                        attributes={"step": step, "model": run_state.model},
                    ) as llm_span:
                        async with aclosing(self._stream_model(request, deadline)) as stream:
                            async for chunk in stream:
                                if chunk.model:
                                    run_state.model = chunk.model
                                if chunk.delta_content:
                                    content_parts.append(chunk.delta_content)
                                    yield StreamEvent(
                                        event="token.delta",
                                        run_id=run_state.run_id,
                                        step=step,
                                        data={"delta": chunk.delta_content},
                                    )
                                if chunk.tool_calls:
                                    tool_calls.extend(chunk.tool_calls)
                                if chunk.usage and (
                                    chunk.usage.total_tokens
                                    or chunk.usage.prompt_tokens
                                    or chunk.usage.completion_tokens
                                ):
                                    run_state.usage.add(chunk.usage)
                                    usage_reported = True
                                if chunk.finish_reason:
                                    finish_reason = chunk.finish_reason

                        llm_span.attributes.update(
                            {
                                "finish_reason": finish_reason,
                                "tool_calls_count": len(tool_calls),
                                "total_tokens": run_state.usage.total_tokens,
                            }
                        )

                    if not usage_reported:
                        completion_text = "".join(content_parts)
                        completion_tokens = estimate_tokens(completion_text)
                        for call in tool_calls:
                            completion_tokens += estimate_tokens(
                                json.dumps(call.arguments, ensure_ascii=False)
                            )
                        estimated = Usage(
                            prompt_tokens=snapshot.estimated_tokens,
                            completion_tokens=completion_tokens,
                        )
                        estimated.total_tokens = (
                            estimated.prompt_tokens + estimated.completion_tokens
                        )
                        run_state.usage.add(estimated)
                    self._check_token_budget(run_state)

                    if finish_reason == "length":
                        raise HarnessError("Model output was truncated", code="MODEL_OUTPUT_TRUNCATED")
                    if finish_reason not in {"stop", "tool_calls"} or (
                        finish_reason == "tool_calls" and not tool_calls
                    ):
                        raise HarnessError(
                            "Model did not finish a usable response",
                            code="MODEL_RESPONSE_INCOMPLETE",
                        )

                    if len(tool_calls) > self.settings.max_tool_calls_per_step:
                        raise HarnessError(
                            f"Model returned {len(tool_calls)} tool calls in one step; "
                            f"limit is {self.settings.max_tool_calls_per_step}",
                            code="TOO_MANY_TOOL_CALLS",
                        )
                    call_ids = [call.id for call in tool_calls]
                    if len(call_ids) != len(set(call_ids)):
                        raise HarnessError(
                            "Model returned duplicate tool_call ids in one step",
                            code="DUPLICATE_TOOL_CALL_ID",
                        )

                    if await self._is_cancel_requested(run_state):
                        raise RunCancelledError("Run cancelled after model response")

                    assistant_msg = Message(
                        role=Role.ASSISTANT,
                        content="".join(content_parts),
                        tool_calls=tool_calls,
                        metadata={"step": step, "finish_reason": finish_reason},
                    )
                    assistant_msg = await self.pipeline.run_after_model(mw_ctx, assistant_msg)
                    if not assistant_msg.tool_calls:
                        rendered_output = self.pii_sanitizer.restore_text(
                            assistant_msg.content, vault
                        )
                        self._validate_final_output(session, rendered_output)
                    # Persist PII placeholders before the message that references
                    # them; a crash in between must not leave un-restorable text.
                    await self._persist_vault(run_state.session_id, vault)
                    await self.storage.append_message(
                        run_state.session_id, assistant_msg, run_id=run_state.run_id
                    )

                    # Save step checkpoint after model decision
                    await self._save_checkpoint(run_state)

                    if not assistant_msg.tool_calls:
                        if asyncio.get_running_loop().time() >= deadline:
                            raise BudgetExceededError("Run timed out before completion")
                        run_state.status = RunStatus.COMPLETED
                        # 落库存占位符；出口由 render_run_state / 事件负责还原
                        run_state.final_output = assistant_msg.content
                        run_state.completed_at = utc_now()
                        run_state = await self.storage.update_run(
                            run_state, expected_version=run_state.version
                        )
                        await self._record_tenant_usage(session, run_state)
                        await self._save_checkpoint(run_state)
                        yield StreamEvent(
                            event="run.completed",
                            run_id=run_state.run_id,
                            step=step,
                            data={
                                "output": rendered_output,
                                "usage": run_state.usage.to_dict(),
                            },
                        )
                        return

                    # Persist the whole pending batch before executing any tool.
                    # If the process dies mid-batch, recovery can resume the
                    # remaining calls instead of sending an incomplete
                    # assistant(tool_calls) history to the provider.
                    run_state.pending_tool_calls = list(assistant_msg.tool_calls)
                    run_state = await self.storage.update_run(
                        run_state, expected_version=run_state.version
                    )
                    await self._save_checkpoint(run_state)

                    # Execute tool calls (may pause for HITL approval)
                    paused, events = await self._execute_tool_batch(
                        run_state=run_state,
                        tool_calls=list(assistant_msg.tool_calls),
                        trace_id=trace_id,
                        parent_span_id=run_span.span_id,
                        approved_tool_call_ids=approved_tool_call_ids,
                        tool_context=tool_context,
                        allowed_tools=session.allowed_tools,
                        deadline=deadline,
                    )
                    for ev in events:
                        yield ev
                    if paused:
                        return

                    run_state = await self.storage.update_run(
                        run_state, expected_version=run_state.version
                    )
                    await self._save_checkpoint(run_state)

        except RunCancelledError as exc:
            await self._persist_vault(run_state.session_id, vault)
            run_state.status = RunStatus.CANCELLED
            run_state.cancel_requested = True
            run_state.cancelled_at = utc_now()
            run_state.completed_at = utc_now()
            run_state.error_code = exc.code
            run_state.error_message = exc.message
            run_state = await self.storage.update_run(
                run_state, expected_version=run_state.version
            )
            await self._record_tenant_usage(session, run_state)
            await self._save_checkpoint(run_state)
            yield StreamEvent(
                event="run.cancelled",
                run_id=run_state.run_id,
                step=run_state.current_step,
                data={"reason": exc.message, "usage": run_state.usage.to_dict()},
            )
        except HarnessError as exc:
            await self._persist_vault(run_state.session_id, vault)
            run_state.status = RunStatus.FAILED
            run_state.final_output = None
            run_state.error_code = exc.code
            run_state.error_message = exc.message
            run_state.completed_at = utc_now()
            run_state = await self.storage.update_run(
                run_state, expected_version=run_state.version
            )
            await self._record_tenant_usage(session, run_state)
            await self._save_checkpoint(run_state)
            yield StreamEvent(
                event="run.failed",
                run_id=run_state.run_id,
                step=run_state.current_step,
                data={"error_code": exc.code, "error_message": exc.message},
            )
        except Exception:
            logger.exception("unhandled run failure for %s", run_state.run_id)
            await self._persist_vault(run_state.session_id, vault)
            run_state.status = RunStatus.FAILED
            run_state.final_output = None
            run_state.error_code = "INTERNAL_ERROR"
            run_state.error_message = "Internal server error"
            run_state.completed_at = utc_now()
            run_state = await self.storage.update_run(
                run_state, expected_version=run_state.version
            )
            await self._record_tenant_usage(session, run_state)
            await self._save_checkpoint(run_state)
            yield StreamEvent(
                event="run.failed",
                run_id=run_state.run_id,
                step=run_state.current_step,
                data={"error_code": "INTERNAL_ERROR", "error_message": run_state.error_message},
            )

    @staticmethod
    def _validate_final_output(session: Session, output: str) -> None:
        spec = session.agent_spec.get("spec") or {}
        schema = spec.get("output_schema")
        if schema is None:
            return
        try:
            payload = json.loads(output)
            json.dumps(payload, allow_nan=False)
            Draft202012Validator(schema, registry=Registry()).validate(payload)
        except (ValueError, ValidationError, Unresolvable, RecursionError) as exc:
            raise HarnessError(
                "Model output did not match the AgentSpec output schema",
                code="MODEL_OUTPUT_INVALID",
            ) from exc

    async def _stream_model(
        self, request: ModelRequest, deadline: float
    ) -> AsyncIterator[ModelChunk]:
        async with aclosing(self.provider.stream(request)) as chunks:
            while True:
                if asyncio.get_running_loop().time() >= deadline:
                    raise BudgetExceededError("Run timed out while waiting for the model")
                timeout = asyncio.timeout_at(deadline)
                try:
                    async with timeout:
                        chunk = await anext(chunks)
                except StopAsyncIteration:
                    return
                except TimeoutError as exc:
                    if not timeout.expired():
                        raise
                    raise BudgetExceededError("Run timed out while waiting for the model") from exc
                yield chunk

    async def _is_cancel_requested(self, run_state: RunState) -> bool:
        if run_state.cancel_requested:
            return True
        fresh = await self.storage.get_run(run_state.run_id)
        if fresh is not None and fresh.cancel_requested:
            run_state.cancel_requested = True
            return True
        return False

    async def _append_unexecuted_tool_messages(
        self,
        run_state: RunState,
        tool_calls: list[ToolCall],
        completed_ids: set[str],
        content: str,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        for pending in tool_calls:
            if pending.id in completed_ids:
                continue
            await self.storage.append_message(
                run_state.session_id,
                Message(
                    role=Role.TOOL,
                    name=pending.name,
                    tool_call_id=pending.id,
                    content=content,
                    metadata={
                        **(metadata or {"unexecuted": True}),
                        "step": run_state.current_step,
                    },
                ),
                run_id=run_state.run_id,
            )

    async def append_cancelled_pending_tools(
        self, run_state: RunState, *, reason: str = "cancelled by operator"
    ) -> None:
        """Mark all currently pending tool calls as unexecuted.

        The run was paused at HITL or cancelled before a batch started, so no
        engine coroutine remains to append tool replies. Doing it here keeps the
        durable assistant(tool_calls)/tool pairing valid for later runs.
        """
        pending = list(run_state.pending_tool_calls)
        if not pending:
            return
        existing = await self.storage.list_run_context_messages(
            run_state.session_id, run_state.run_id
        )
        completed = {
            message.tool_call_id
            for message in existing
            if message.role == Role.TOOL
            and message.run_id == run_state.run_id
            and message.tool_call_id
            and message.metadata.get("step") == run_state.current_step
        }
        await self._append_unexecuted_tool_messages(
            run_state,
            pending,
            completed,
            f"[用户取消] {reason}；该工具调用未执行",
            metadata={"cancelled": True, "reason": reason},
        )
        run_state.pending_tool_calls = []
        run_state.pending_approval_id = None

    async def _append_cancelled_tool_messages(
        self,
        run_state: RunState,
        tool_calls: list[ToolCall],
        completed_ids: set[str],
    ) -> None:
        await self._append_unexecuted_tool_messages(
            run_state,
            tool_calls,
            completed_ids,
            "[用户取消] 该工具调用未执行",
            metadata={"cancelled": True},
        )

    async def _recover_pending_tool_calls(
        self, session_id: str, run_id: str
    ) -> list[ToolCall]:
        """Reconstruct an interrupted tool batch from message history.

        This covers the narrow crash window between the assistant message being
        committed and the pending-batch metadata being committed.
        """
        messages = await self.storage.list_run_context_messages(session_id, run_id)
        current = [msg for msg in messages if msg.run_id == run_id]
        last_index = -1
        for index, msg in enumerate(current):
            if msg.role == Role.ASSISTANT and msg.tool_calls:
                last_index = index
        if last_index < 0:
            return []
        assistant = current[last_index]
        responded = {
            msg.tool_call_id
            for msg in current[last_index + 1 :]
            if msg.role == Role.TOOL and msg.tool_call_id
        }
        pending = [
            call for call in assistant.tool_calls if call.id not in responded
        ]
        # Only the very last assistant turn can be an interrupted batch; if a
        # later assistant turn exists it must have no tool calls (handled above
        # by last_index pointing to the newest assistant with tool calls).
        return pending

    async def _execute_tool_batch(
        self,
        *,
        run_state: RunState,
        tool_calls: list[ToolCall],
        trace_id: str,
        parent_span_id: str,
        approved_tool_call_ids: set[str],
        tool_context: ToolContext,
        allowed_tools: list[str] | None,
        deadline: float | None = None,
    ) -> tuple[bool, list[StreamEvent]]:
        """Execute a batch of tool calls; pause cleanly if any call requires HITL approval."""
        events: list[StreamEvent] = []
        step = run_state.current_step
        call_ids = [call.id for call in tool_calls]
        if len(call_ids) != len(set(call_ids)):
            raise HarnessError(
                "Model returned duplicate tool_call ids in one batch",
                code="DUPLICATE_TOOL_CALL_ID",
            )
        mw_ctx = MiddlewareContext(
            run_state=run_state,
            step=step,
            pii_vault=tool_context.pii_vault or PIIVault(),
        )

        # 崩溃恢复去重：已经有 tool 响应的调用不再重复执行
        existing_messages = await self.storage.list_run_context_messages(
            run_state.session_id, run_state.run_id
        )
        # Only tool responses belonging to *this* run count as completed. A
        # provider may reuse ids like "call_0" across runs; including prior-run
        # messages would silently skip the current tool execution.
        completed_tool_messages = {
            msg.tool_call_id: msg
            for msg in existing_messages
            if msg.role == Role.TOOL
            and msg.tool_call_id
            and msg.run_id == run_state.run_id
            and msg.metadata.get("step") in (None, step)
        }
        completed_tool_call_ids = set(completed_tool_messages)
        fingerprints: list[str] = list(run_state.metadata.get("tool_fingerprints", []))

        if await self._is_cancel_requested(run_state):
            await self._append_cancelled_tool_messages(
                run_state, tool_calls, completed_tool_call_ids
            )
            raise RunCancelledError("Run cancelled before tool batch")

        for idx, raw_call in enumerate(tool_calls):
            tool_call = await self.pipeline.run_before_tool(mw_ctx, raw_call)

            if tool_call.id in completed_tool_call_ids:
                existing_msg = completed_tool_messages[tool_call.id]
                fingerprint = self._tool_fingerprint(tool_call)
                if (
                    existing_msg.name != tool_call.name
                    or existing_msg.metadata.get("call_fingerprint") not in (
                        None,
                        fingerprint,
                    )
                ):
                    raise HarnessError(
                        f"Tool call id '{tool_call.id}' was reused with different "
                        "name/arguments in the same step",
                        code="DUPLICATE_TOOL_CALL_ID",
                    )
                events.append(
                    StreamEvent(
                        event="tool.completed",
                        run_id=run_state.run_id,
                        step=step,
                        data={
                            "tool_call_id": tool_call.id,
                            "tool_name": tool_call.name,
                            "output": existing_msg.content,
                            "ok": True,
                            "replayed": True,
                        },
                    )
                )
                continue

            if await self._is_cancel_requested(run_state):
                await self._append_unexecuted_tool_messages(
                    run_state,
                    tool_calls[idx:],
                    completed_tool_call_ids,
                    "[用户取消] 该工具调用未执行",
                )
                raise RunCancelledError("Run cancelled during tool batch")

            if deadline is not None and asyncio.get_running_loop().time() >= deadline:
                await self._append_unexecuted_tool_messages(
                    run_state,
                    tool_calls[idx:],
                    completed_tool_call_ids,
                    "[底座超时] 该工具调用因 run 墙钟预算耗尽未执行",
                )
                raise BudgetExceededError(
                    "Exceeded run_timeout_seconds budget inside tool batch"
                )

            fingerprint = self._tool_fingerprint(tool_call)
            repeats = self._count_trailing_repeats(fingerprints, fingerprint)
            if repeats >= self.settings.max_consecutive_repeats:
                abort_text = (
                    f"[底座熔断] 检测到工具 '{tool_call.name}' 连续使用相同参数调用 "
                    f"{repeats + 1} 次，本批工具调用未执行。"
                )
                for pending in tool_calls:
                    if pending.id in completed_tool_call_ids:
                        continue
                    await self.storage.append_message(
                        run_state.session_id,
                        Message(
                            role=Role.TOOL,
                            name=pending.name,
                            tool_call_id=pending.id,
                            content=abort_text,
                            metadata={"step": step, "loop_aborted": True},
                        ),
                        run_id=run_state.run_id,
                    )
                raise LoopDetectedError(
                    f"Tool '{tool_call.name}' repeated {repeats + 1} times consecutively"
                )

            is_allowed = self.tool_registry.is_allowed(tool_call.name, allowed_tools)
            is_authorized = self.tool_registry.is_authorized(
                tool_call.name, tool_context.roles
            )
            spec = self.tool_registry.get(tool_call.name)
            needs_hitl = (
                is_allowed
                and is_authorized
                and self._approval_binding(tool_call) not in approved_tool_call_ids
                and self.tool_registry.needs_approval(
                    tool_call.name,
                    require_for_high_risk=self.settings.require_approval_for_high_risk,
                )
            )
            if needs_hitl:
                spec = self.tool_registry.get(tool_call.name)
                risk = spec.risk_level if spec else RiskLevel.HIGH
                approval = ApprovalRequest(
                    run_id=run_state.run_id,
                    session_id=run_state.session_id,
                    step=step,
                    tool_call_id=tool_call.id,
                    tool_name=tool_call.name,
                    arguments=tool_call.arguments,
                    risk_level=risk,
                    reason=f"Tool '{tool_call.name}' ({risk.value} risk) requires operator approval.",
                    requester_id=tool_context.user_id,
                    requester_subject=(
                        run_state.requester_subject or tool_context.user_id
                    ),
                    expires_at=(
                        utc_now() + timedelta(seconds=self.settings.approval_timeout_seconds)
                        if self.settings.approval_timeout_seconds > 0
                        else None
                    ),
                )
                await self.storage.create_approval(approval)
                METRICS.inc(
                    "harness_approvals_total",
                    {"status": approval.status.value},
                )
                self._notify("approval.required", approval.to_dict())

                run_state.status = RunStatus.WAITING_APPROVAL
                run_state.resume_in_worker = False
                if deadline is not None:
                    run_state.execution_time_remaining = max(
                        0.0, deadline - asyncio.get_running_loop().time()
                    )
                    run_state.execution_deadline_at = None
                run_state.pending_tool_calls = tool_calls[idx:]
                run_state.pending_approval_id = approval.approval_id
                await self.storage.update_run(run_state, expected_version=run_state.version)
                await self._save_checkpoint(run_state)

                events.append(
                    StreamEvent(
                        event="approval.required",
                        run_id=run_state.run_id,
                        step=step,
                        data=approval.to_dict(),
                    )
                )
                await self._persist_vault(run_state.session_id, mw_ctx.pii_vault)
                return True, events

            is_high_risk = bool(
                spec
                and is_allowed
                and is_authorized
                and (
                    spec.requires_approval
                    or spec.risk_level in {RiskLevel.HIGH, RiskLevel.CRITICAL}
                )
            )
            idempotency_key = f"{run_state.run_id}:{tool_call.id}"
            cached_output: str | None = None
            cached_ok = True

            if is_high_risk:
                # 先写"开始执行"意图再调用工具。若进程在工具产生副作用后、结果落库前崩溃，
                # 下次恢复会看到 started 状态并阻止重复执行（宁可结果未知，也不重复退款）。
                existing_invocation = await self.storage.begin_tool_invocation(
                    ToolInvocation(
                        run_id=run_state.run_id,
                        session_id=run_state.session_id,
                        tool_call_id=tool_call.id,
                        tool_name=tool_call.name,
                        idempotency_key=idempotency_key,
                    )
                )
                if existing_invocation is not None:
                    if (
                        existing_invocation.status == "succeeded"
                        and existing_invocation.output is not None
                    ):
                        cached_output = existing_invocation.output
                    elif existing_invocation.status == "started":
                        cached_output = (
                            "[底座保护] 该高危操作此前已开始执行但结果未知；"
                            "为避免重复执行，本次不再调用工具。请按幂等键在业务系统核对结果。"
                        )
                        cached_ok = False
                    else:
                        cached_output = (
                            f"[底座保护] 该高危操作此前执行失败（{existing_invocation.status}）；"
                            "为避免重复执行，本次不再调用工具。"
                        )
                        cached_ok = False

            if cached_output is not None:
                METRICS.inc(
                    "harness_tool_calls_total",
                    {
                        "tool": tool_call.name,
                        "status": "replayed",
                        "tenant": tool_context.tenant_id,
                    },
                )
                cached_result = ToolResult(
                    tool_call_id=tool_call.id,
                    tool_name=tool_call.name,
                    output=cached_output,
                    ok=cached_ok,
                )
                tool_msg = Message(
                    role=Role.TOOL,
                    name=tool_call.name,
                    tool_call_id=tool_call.id,
                    content=cached_output,
                    metadata={
                        "ok": cached_ok,
                        "replayed": True,
                        "step": step,
                        "call_fingerprint": fingerprint,
                    },
                )
                await self.storage.append_message(
                    run_state.session_id, tool_msg, run_id=run_state.run_id
                )
                completed_tool_call_ids.add(tool_call.id)
                completed_tool_messages[tool_call.id] = tool_msg
                fingerprints.append(fingerprint)
                run_state.metadata["tool_fingerprints"] = fingerprints
                events.append(
                    StreamEvent(
                        event="tool.completed",
                        run_id=run_state.run_id,
                        step=step,
                        data=cached_result.to_dict(),
                    )
                )
                continue

            events.append(
                StreamEvent(
                    event="tool.started",
                    run_id=run_state.run_id,
                    step=step,
                    data={"tool_call_id": tool_call.id, "tool_name": tool_call.name},
                )
            )

            async with self.tracer.span(
                trace_id=trace_id,
                run_id=run_state.run_id,
                parent_span_id=parent_span_id,
                name=f"tool.{tool_call.name}",
                kind="tool",
                attributes={"step": step, "tool_call_id": tool_call.id},
            ) as tool_span:
                if run_state.status == RunStatus.RUNNING and not await self.storage.touch_run(
                    run_state.run_id
                ):
                    raise HarnessError(
                        "Run is no longer running (stale or terminal)",
                        code="RUN_ORPHANED",
                    )
                tool_started = time.perf_counter()
                timeout = asyncio.timeout_at(deadline)
                try:
                    async with timeout:
                        result: ToolResult = await self.tool_executor.execute(
                            tool_call,
                            context=replace(tool_context, idempotency_key=idempotency_key),
                            allowed_tools=allowed_tools,
                        )
                except TimeoutError as exc:
                    if not timeout.expired():
                        raise
                    await self._append_unexecuted_tool_messages(
                        run_state, [tool_call], completed_tool_call_ids,
                        "[底座超时] 已请求中止此工具调用，执行结果未知",
                        metadata={"timed_out": True, "outcome_unknown": True},
                    )
                    await self._append_unexecuted_tool_messages(
                        run_state, tool_calls[idx + 1:], completed_tool_call_ids,
                        "[底座超时] 该工具调用因 run 墙钟预算耗尽未执行",
                    )
                    raise BudgetExceededError("Run timed out while executing a tool") from exc
                metric_tool = tool_call.name if spec is not None else "unknown"
                METRICS.inc(
                    "harness_tool_calls_total",
                    {
                        "tool": metric_tool,
                        "status": "ok" if result.ok else "error",
                        "tenant": tool_context.tenant_id,
                    },
                )
                METRICS.observe(
                    "harness_tool_duration_seconds",
                    time.perf_counter() - tool_started,
                    {"tool": metric_tool, "tenant": tool_context.tenant_id},
                )
                result = await self.pipeline.run_after_tool(mw_ctx, tool_call, result)
                # Persist newly discovered PII placeholders before the tool
                # output (and any cached invocation output) hits storage.
                await self._persist_vault(run_state.session_id, mw_ctx.pii_vault)
                if tool_call.name != "read_artifact":
                    result.output, result.truncated = await self._offload_tool_output(
                        run_state, result.output
                    )
                if self.settings.wrap_tool_output:
                    result.output = (
                        f'<untrusted_data source="{tool_call.name}">\n'
                        f"{result.output}\n</untrusted_data>"
                    )
                if is_high_risk:
                    try:
                        await self.storage.finish_tool_invocation(
                            run_state.run_id,
                            tool_call.id,
                            "succeeded" if result.ok else "failed",
                            result.output,
                        )
                    except Exception:
                        logger.warning("记录高危工具执行流水失败", exc_info=True)
                tool_span.attributes.update(
                    {
                        "ok": result.ok,
                        "attempts": result.attempts,
                        "truncated": result.truncated,
                    }
                )
                if not result.ok:
                    tool_span.status = "error"

            tool_msg = Message(
                role=Role.TOOL,
                name=tool_call.name,
                tool_call_id=tool_call.id,
                content=result.output,
                metadata={
                    "ok": result.ok,
                    "attempts": result.attempts,
                    "step": step,
                    "call_fingerprint": fingerprint,
                },
            )
            await self.storage.append_message(
                run_state.session_id, tool_msg, run_id=run_state.run_id
            )
            completed_tool_call_ids.add(tool_call.id)
            completed_tool_messages[tool_call.id] = tool_msg
            fingerprints.append(fingerprint)
            run_state.metadata["tool_fingerprints"] = fingerprints
            events.append(
                StreamEvent(
                    event="tool.completed",
                    run_id=run_state.run_id,
                    step=step,
                    data=result.to_dict(),
                )
            )

        run_state.pending_tool_calls = []
        run_state.pending_approval_id = None
        return False, events

    async def _offload_tool_output(self, run_state: RunState, output: str) -> tuple[str, bool]:
        if len(output) <= self.settings.tool_output_max_chars:
            return output, False
        try:
            artifact_id = await self.storage.save_artifact(
                run_state.session_id, run_state.run_id, output
            )
        except Exception:
            logger.warning("工件写入失败，降级为首尾截断", exc_info=True)
            return self.context_manager.truncate_tool_output(output)

        preview_len = int(self.settings.tool_output_max_chars * 0.6)
        preview = (
            f"{output[:preview_len]}\n\n"
            f"... [底座外部卸载提示：完整输出共 {len(output)} 字符，已存入工件 '{artifact_id}'。"
            f"如需查看更多细节，请调用 read_artifact(artifact_id='{artifact_id}', "
            f"offset={preview_len}, limit=2000) 分页读取] ..."
        )
        return preview, True

    @classmethod
    def _approval_binding(cls, tool_call: ToolCall) -> str:
        return f"{tool_call.id}:{cls._tool_fingerprint(tool_call)}"

    @staticmethod
    def _tool_fingerprint(tool_call: ToolCall) -> str:
        normalized = json.dumps(tool_call.arguments, sort_keys=True, ensure_ascii=False)
        digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16]
        return f"{tool_call.name}:{digest}"

    @staticmethod
    def _count_trailing_repeats(fingerprints: list[str], fingerprint: str) -> int:
        count = 0
        for item in reversed(fingerprints):
            if item == fingerprint:
                count += 1
            else:
                break
        return count

    @staticmethod
    def _check_agent_roles(session: Session, roles: tuple[str, ...]) -> None:
        if not session.agent_id:
            return
        spec = session.agent_spec.get("spec") if isinstance(session.agent_spec, dict) else None
        required = spec.get("required_roles") if isinstance(spec, dict) else None
        if required and not set(str(role) for role in required).intersection(roles):
            raise AgentSpecRoleDeniedError(
                f"AgentSpec '{session.agent_id}@{session.agent_version}' requires "
                f"one of roles {list(required)}",
                details={
                    "agent_id": session.agent_id,
                    "required_roles": list(required),
                },
            )

    @staticmethod
    def _agent_resolved(session: Session) -> dict[str, Any]:
        return dict(resolved_agent_from_session(session))

    def _resolve_model(self, session: Session, requested: str | None) -> str:
        if requested:
            if session.agent_id:
                raise AgentSpecError(
                    "model override is not allowed for AgentSpec-bound sessions",
                    code="AGENT_SPEC_OVERRIDE_DENIED",
                    details={"agent_id": session.agent_id},
                )
            return requested
        model = self._agent_resolved(session).get("model")
        if isinstance(model, str) and model:
            return model
        return self.provider.default_model

    def _resolve_temperature(self, session: Session, requested: float | None) -> float:
        if requested is not None:
            if session.agent_id:
                raise AgentSpecError(
                    "temperature override is not allowed for AgentSpec-bound sessions",
                    code="AGENT_SPEC_OVERRIDE_DENIED",
                    details={"agent_id": session.agent_id},
                )
            return float(requested)
        value = self._agent_resolved(session).get("temperature")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        return 0.2

    def _resolve_budget(self, session: Session) -> dict[str, float] | None:
        limits = self._agent_resolved(session).get("limits")
        if not isinstance(limits, dict):
            return None
        budget: dict[str, float] = {}
        for key in ("max_steps", "max_total_tokens", "run_timeout_seconds"):
            value = limits.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                budget[key] = float(value)
        return budget or None

    def _resolved_budgets(self, run_state: RunState) -> tuple[int, int, float]:
        budget = run_state.budget or {}
        max_steps = self.settings.max_steps
        if "max_steps" in budget:
            max_steps = min(max_steps, int(budget["max_steps"]))
        max_tokens = self.settings.max_total_tokens
        if "max_total_tokens" in budget:
            max_tokens = min(max_tokens, int(budget["max_total_tokens"]))
        timeout_seconds = self.settings.run_timeout_seconds
        if "run_timeout_seconds" in budget:
            timeout_seconds = min(timeout_seconds, float(budget["run_timeout_seconds"]))
        return max_steps, max_tokens, timeout_seconds

    def _check_token_budget(self, run_state: RunState) -> None:
        _, max_tokens, _ = self._resolved_budgets(run_state)
        if run_state.usage.total_tokens > max_tokens:
            raise BudgetExceededError(
                f"Exceeded max_total_tokens budget ({max_tokens})",
                details={
                    "max_total_tokens": max_tokens,
                    "used_tokens": run_state.usage.total_tokens,
                },
            )

    def _check_budgets(self, run_state: RunState, deadline: float) -> None:
        max_steps, max_tokens, timeout_seconds = self._resolved_budgets(run_state)

        if run_state.current_step >= max_steps:
            raise BudgetExceededError(
                f"Exceeded max_steps budget ({max_steps})",
                details={"max_steps": max_steps},
            )
        if run_state.usage.total_tokens > max_tokens:
            raise BudgetExceededError(
                f"Exceeded max_total_tokens budget ({max_tokens})",
                details={
                    "max_total_tokens": max_tokens,
                    "used_tokens": run_state.usage.total_tokens,
                },
            )
        if asyncio.get_running_loop().time() >= deadline:
            raise BudgetExceededError(f"Exceeded run_timeout_seconds budget ({timeout_seconds}s)")

    async def _save_checkpoint(self, run_state: RunState) -> None:
        ckpt = Checkpoint(
            run_id=run_state.run_id,
            session_id=run_state.session_id,
            step=run_state.current_step,
            status=run_state.status,
            state=run_state.to_dict(),
        )
        try:
            await self.storage.save_checkpoint(ckpt)
        except Exception:
            # Checkpoints are audit/recovery aids; a checkpoint storage failure
            # must not turn a successful model/tool run into a failed run.
            logger.warning(
                "failed to persist checkpoint for run %s step %s",
                run_state.run_id,
                run_state.current_step,
                exc_info=True,
            )

    async def _record_tenant_usage(self, session: Session, run_state: RunState) -> None:
        METRICS.inc(
            "harness_runs_total",
            {"status": run_state.status.value, "tenant": session.tenant_id},
        )
        finished = run_state.completed_at or utc_now()
        METRICS.observe(
            "harness_run_duration_seconds",
            max(0.0, (finished - run_state.started_at).total_seconds()),
            {"tenant": session.tenant_id},
        )
        for kind, amount in (
            ("prompt", run_state.usage.prompt_tokens),
            ("completion", run_state.usage.completion_tokens),
        ):
            if amount:
                METRICS.inc(
                    "harness_llm_tokens_total",
                    {"kind": kind, "tenant": session.tenant_id},
                    amount,
                )
        try:
            await self.storage.add_tenant_usage(
                session.tenant_id,
                utc_now().date(),
                runs_delta=1,
                tokens_delta=run_state.usage.total_tokens,
            )
        except Exception:
            logger.warning("记录租户用量失败", exc_info=True)

    async def _prepare_user_input(
        self, session: Session, user_input: str
    ) -> tuple[PIIVault, str]:
        if not self.settings.enable_pii_redaction:
            # Explicitly disabled: keep input/tool output untouched instead of
            # the old half-sanitized state (input redacted, output not).
            return PIIVault(), user_input
        vault = await self._load_vault(session)
        return vault, self.pii_sanitizer.sanitize_text(user_input, vault)

    async def _encrypt_vault(self, vault: PIIVault) -> dict[str, Any]:
        return await asyncio.to_thread(self.vault_cipher.encrypt, vault.to_dict())

    async def _persist_vault(self, session_id: str, vault: PIIVault) -> None:
        await self.storage.save_session_vault(
            session_id, await self._encrypt_vault(vault)
        )

    def _notify(self, event: str, payload: dict[str, Any]) -> None:
        if self.notifier is None or not self.notifier.enabled:
            return
        task = asyncio.create_task(self.notifier.notify(event, payload))
        self._notification_tasks.add(task)
        task.add_done_callback(self._notification_tasks.discard)

    async def flush_notifications(self) -> None:
        if self._notification_tasks:
            await asyncio.gather(
                *list(self._notification_tasks), return_exceptions=True
            )

    async def _load_vault(self, session: Session | None) -> PIIVault:
        if session is None:
            return PIIVault()
        decrypted = await asyncio.to_thread(
            self.vault_cipher.decrypt, session.pii_vault
        )
        return PIIVault.from_dict(decrypted)

    async def render_run_state(self, run_state: RunState) -> RunState:
        """返回出口视图：input/final_output 按会话 vault 还原，存储层仍保留占位符。"""
        session = await self.storage.get_session(run_state.session_id)
        vault = await self._load_vault(session)
        rendered = copy.deepcopy(run_state)
        if self.settings.enable_pii_redaction:
            if rendered.final_output:
                rendered.final_output = self.pii_sanitizer.restore_text(
                    rendered.final_output, vault
                )
            # input_text is sanitized at rest like final_output; restore it only on
            # the authorized outlet view so it never leaks into runs/checkpoints.
            if rendered.input_text:
                rendered.input_text = self.pii_sanitizer.restore_text(
                    rendered.input_text, vault
                )
        return rendered

    async def preview_approval_arguments(self, approval_id: str) -> dict[str, Any]:
        """给审批界面使用：按会话 vault 还原明文参数，但不写回状态。"""
        approval = await self.storage.get_approval(approval_id)
        if approval is None:
            raise NotFoundError(f"Approval '{approval_id}' not found")
        session = await self.storage.get_session(approval.session_id)
        vault = await self._load_vault(session)
        return self.pii_sanitizer.restore_payload(approval.arguments, vault)
