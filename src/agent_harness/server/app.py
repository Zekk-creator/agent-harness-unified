"""FastAPI HTTP and SSE application for Agent Harness."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from dataclasses import replace
from contextlib import aclosing, asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse

from agent_harness.core.api_keys import hash_api_key
from agent_harness.core.auth import JWTVerificationError, JWTVerifier
from agent_harness.core.metrics import METRICS
from agent_harness.core.tenant_context import tenant_context
from agent_harness.core.errors import (
    AgentSpecConflictError,
    AgentSpecError,
    AgentSpecNotFoundError,
    AgentSpecRoleDeniedError,
    AgentSpecTenantDeniedError,
    ApprovalExpiredError,
    ApprovalForbiddenError,
    ApprovalSelfReviewError,
    ConcurrencyConflictError,
    ConflictError,
    GuardrailViolationError,
    HarnessError,
    NotFoundError,
    TenantQuotaExceededError,
    TenantRateLimitError,
)
from agent_harness.core.spec import (
    AgentSpec,
    StoredAgentSpec,
    TenantAgentPolicy,
    resolve_agent_spec,
)
from agent_harness.core.types import (
    ApprovalDecision,
    ApprovalStatus,
    IdempotencyRecord,
    RunEvent,
    RunState,
    RunStatus,
    Session,
    StreamEvent,
    TERMINAL_RUN_EVENTS,
    TERMINAL_RUN_STATUSES,
    new_id,
    utc_now,
)
from agent_harness.server.deps import HarnessContainer, build_container
from agent_harness.server.schemas import (
    CreateRunRequest,
    CreateSessionRequest,
    DecideApprovalRequest,
    PublishAgentRequest,
    ResumeRunRequest,
)


logger = logging.getLogger("agent_harness.server")
_SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}

# User-controlled metadata must never be able to forge harness-internal state
# such as compaction instructions, budgets, trace ids or the resume lock.
_RESERVED_SESSION_METADATA = {"compacted_summary", "compacted_message_ids"}
_RESERVED_RUN_METADATA = {
    "trace_id",
    "tool_fingerprints",
    "_budget",
    "_temperature",
    "_pending_tool_calls",
    "_pending_approval_id",
    "_execution_token",
    "_execution_started_at",
    "_requester_subject",
}


def _sanitize_metadata(metadata: dict[str, Any], reserved: set[str]) -> dict[str, Any]:
    return {
        key: value
        for key, value in metadata.items()
        if key not in reserved and not key.startswith("_harness_")
    }


def create_app(container: HarnessContainer | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    app_container = container or build_container()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await app_container.startup()
        try:
            yield
        finally:
            await app_container.shutdown()

    production = (app_container.settings.env or "").lower() == "production"
    app = FastAPI(
        title="Agent Harness Runtime API",
        version="0.1.0",
        description="Application-level AI Agent Runtime with OpenAI-compatible protocol and PostgreSQL persistence.",
        lifespan=lifespan,
        docs_url=None if production else "/docs",
        redoc_url=None if production else "/redoc",
        openapi_url=None if production else "/openapi.json",
    )
    app.state.container = app_container
    jwt_verifier = (
        JWTVerifier(app_container.settings.jwt)
        if app_container.settings.jwt.enabled
        else None
    )
    app.state.jwt_verifier = jwt_verifier

    def request_principal(request: Request) -> dict[str, Any] | None:
        return getattr(request.state, "principal", None)

    def principal_subject(principal: dict[str, Any] | None) -> str:
        """Server-derived identity used for four-eyes checks, not client labels."""
        if principal is None:
            return "dev"
        if principal.get("auth_type") == "jwt":
            return f"user:{principal.get('user_id') or ''}"
        if principal.get("auth_type") == "api_key":
            return f"key:{principal.get('key_id') or ''}"
        return "legacy"

    def principal_is_admin(principal: dict[str, Any] | None) -> bool:
        """Tenant/user admin role: may cross user boundaries inside one tenant."""
        return bool(
            principal
            and app_container.settings.jwt.admin_role in principal.get("roles", ())
        )

    def principal_is_platform_admin(principal: dict[str, Any] | None) -> bool:
        """Platform-level admin: may mutate the global AgentSpec catalog.

        Tenant-scoped DB API keys must not inherit this power through the generic
        ``admin`` role. The deployment-wide legacy key is already a platform
        credential, so its admin role keeps working for backwards compatibility.
        """
        if principal is None:
            return False
        roles = principal.get("roles", ())
        if principal.get("auth_type") == "legacy":
            return app_container.settings.jwt.admin_role in roles
        role = app_container.settings.platform_admin_role
        return bool(role and role in roles)

    def principal_can_review(principal: dict[str, Any] | None) -> bool:
        if principal is None:
            return False
        roles = principal.get("roles", ())
        return (
            principal_is_platform_admin(principal)
            or app_container.settings.jwt.admin_role in roles
            or app_container.settings.runtime.approval_approver_role in roles
        )

    def require_reviewer_role(request: Request) -> None:
        """Only approver/admin credentials may decide or resume a pending approval.

        In dev mode (no authentication configured) the local operator is trusted.
        """
        principal = request_principal(request)
        if principal is None:
            return
        if not principal_can_review(principal):
            raise ApprovalForbiddenError(
                "approver or admin role is required to decide an approval"
            )

    def resolve_reviewer(approval, request: Request, requested: str) -> str:
        principal = request_principal(request)
        if principal is None:
            # Dev mode without auth: keep operator-supplied reviewer label.
            return requested
        if principal.get("auth_type") == "jwt":
            reviewer = str(principal["user_id"])
        else:
            # DB/legacy API keys have no human identity. Use the supplied label
            # for the audit trail, falling back to the key/auth type.
            reviewer = (requested or "").strip() or str(
                principal.get("key_id") or principal.get("auth_type") or "api_key"
            )
        if principal_is_platform_admin(principal):
            return reviewer
        subject = principal_subject(principal)
        if (
            approval.requester_subject
            and approval.requester_subject == subject
        ) or (
            not approval.requester_subject
            and approval.requester_id
            and approval.requester_id == reviewer
        ):
            raise ApprovalSelfReviewError(
                "requester cannot approve their own request"
            )
        return reviewer

    def request_tenant(request: Request) -> str | None:
        principal = request_principal(request)
        if principal:
            return str(principal["tenant_id"])
        return request.headers.get("X-Tenant-Id")

    def effective_session_roles(
        session: Session, request: Request
    ) -> tuple[str, ...] | None:
        """Intersect the session snapshot with the caller's current roles.

        None means "use the session roles as-is" (dev/CLI); an empty tuple means
        the caller has lost every role the session was created with.
        """
        principal = request_principal(request)
        if principal is None:
            return None
        caller_roles = set(principal.get("roles", ()))
        return tuple(role for role in session.user_roles if role in caller_roles)

    def require_agent_admin(request: Request) -> None:
        """Admin publish/disable endpoints; dev mode (no auth configured) is open."""
        settings = app_container.settings
        auth_enabled = (
            settings.auth_required
            or bool(settings.api_key)
            or jwt_verifier is not None
        )
        if not auth_enabled:
            return
        principal = request_principal(request)
        if principal is None or not principal_is_platform_admin(principal):
            raise HTTPException(
                status_code=403,
                detail=(
                    f"platform admin role '{settings.platform_admin_role}' required"
                ),
            )

    async def tenant_agent_policy(tenant_id: str | None) -> TenantAgentPolicy:
        if not tenant_id:
            return TenantAgentPolicy()
        with tenant_context(tenant_id):
            grants = await app_container.storage.list_tenant_agent_grants(tenant_id)
        return TenantAgentPolicy.from_grants(grants)

    async def get_session_for_request(
        session_id: str, request: Request, *, allow_approver: bool = False
    ):
        tenant = request_tenant(request)
        session = await app_container.storage.get_session(
            session_id, tenant_id=tenant
        )
        if session is None:
            raise NotFoundError(f"Session '{session_id}' not found")
        if tenant and session.tenant_id != tenant:
            # 不区分“不存在”和“无权限”，避免租户探测
            raise NotFoundError(f"Session '{session_id}' not found")
        principal = request_principal(request)
        if principal is not None and principal.get("auth_type") == "jwt":
            can_cross_user = principal_is_admin(principal) or (
                allow_approver and principal_can_review(principal)
            )
            if not can_cross_user and session.user_id != principal.get("user_id"):
                raise NotFoundError(f"Session '{session_id}' not found")
        return session

    async def get_run_for_request(
        run_id: str, request: Request, *, allow_approver: bool = False
    ):
        tenant = request_tenant(request)
        run_state = await app_container.storage.get_run(run_id, tenant_id=tenant)
        if run_state is None:
            raise NotFoundError(f"Run '{run_id}' not found")
        await get_session_for_request(
            run_state.session_id, request, allow_approver=allow_approver
        )
        return run_state

    def ensure_no_spec_override(session, req: CreateRunRequest) -> None:
        """Reject per-run model/temperature overrides before claiming idempotency."""
        if session.agent_id and (req.model or req.temperature is not None):
            raise AgentSpecError(
                "model/temperature overrides are not allowed for AgentSpec-bound sessions",
                code="AGENT_SPEC_OVERRIDE_DENIED",
                details={"agent_id": session.agent_id},
            )

    async def rate_limit_response(tenant_id: str) -> JSONResponse | None:
        quota = await app_container.storage.get_tenant_quota(tenant_id)
        if quota is None or quota.max_requests_per_minute <= 0:
            return None
        window = utc_now().replace(second=0, microsecond=0)
        count = await app_container.storage.increment_rate_limit(tenant_id, window)
        if count <= quota.max_requests_per_minute:
            return None
        METRICS.inc(
            "harness_quota_rejections_total",
            {"reason": "rate_limit", "tenant": tenant_id},
        )
        return JSONResponse(
            status_code=429,
            headers={"Retry-After": "60"},
            content={
                "error": {
                    "code": "TENANT_RATE_LIMITED",
                    "message": "tenant request rate limit exceeded",
                    "details": {
                        "limit": quota.max_requests_per_minute,
                        "window_start": window.isoformat(),
                    },
                }
            },
        )

    async def enforce_run_quota(tenant_id: str) -> int:
        """Fast-path quota check; returns the tenant concurrency cap.

        并发上限只在这里做"尽早失败"的预检查，真正的准入判断由存储层在创建
        Run 的同一事务里再做一次，两个并发提交才不会同时通过。返回值 0 表示
        该租户没有并发上限。拒绝指标由提交入口统一记录，因为同一类错误可能
        来自预检查，也可能来自事务内的权威判断。
        """
        quota = await app_container.storage.get_tenant_quota(tenant_id)
        if quota is None:
            return 0
        limit = quota.max_concurrent_runs if quota.max_concurrent_runs > 0 else 0
        if limit:
            active = await app_container.storage.count_active_runs(tenant_id)
            if active >= limit:
                raise TenantQuotaExceededError(
                    "tenant concurrent run quota exceeded",
                    code="TENANT_CONCURRENCY_EXCEEDED",
                    details={"limit": limit, "active": active},
                )
        if quota.max_tokens_per_day > 0:
            usage = await app_container.storage.get_tenant_usage(
                tenant_id, utc_now().date()
            )
            if usage.tokens_used >= quota.max_tokens_per_day:
                METRICS.inc(
                    "harness_quota_rejections_total",
                    {"reason": "tokens_per_day", "tenant": tenant_id},
                )
                raise TenantQuotaExceededError(
                    "tenant daily token quota exceeded",
                    code="TENANT_TOKEN_QUOTA_EXCEEDED",
                    details={
                        "limit": quota.max_tokens_per_day,
                        "used": usage.tokens_used,
                    },
                )
        return limit

    def note_quota_rejection(exc: BaseException, tenant_id: str) -> None:
        """Count a rejected submission once, whichever check rejected it."""
        if (
            isinstance(exc, TenantQuotaExceededError)
            and exc.code == "TENANT_CONCURRENCY_EXCEEDED"
        ):
            METRICS.inc(
                "harness_quota_rejections_total",
                {"reason": "concurrency", "tenant": tenant_id},
            )

    def run_request_hash(req: CreateRunRequest) -> str:
        payload = {
            "session_id": req.session_id,
            "input": req.input,
            "model": req.model,
            "temperature": req.temperature,
            "metadata": req.metadata,
        }
        encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    async def idempotent_run(
        record: IdempotencyRecord, request_hash: str
    ) -> RunState | None:
        if record.request_hash != request_hash:
            raise ConcurrencyConflictError(
                "Idempotency-Key was reused with a different request payload",
                code="IDEMPOTENCY_PAYLOAD_MISMATCH",
            )
        existing = await app_container.storage.get_run(record.run_id)
        if existing is not None:
            return existing
        age = (utc_now() - record.created_at).total_seconds()
        if age <= app_container.settings.idempotency_orphan_seconds:
            # Another request has claimed the key but has not created its run
            # yet. This is "in progress", not "not found".
            raise ConcurrencyConflictError(
                "Idempotency-Key is already in progress; retry after the run starts",
                code="IDEMPOTENCY_IN_PROGRESS",
            )
        # A previous attempt crashed before creating the run. Reclaim the key
        # instead of returning a permanent 404.
        await app_container.storage.delete_idempotency_record(
            record.tenant_id, record.scope, record.idempotency_key, expected_run_id=record.run_id
        )
        return None

    async def cleanup_unused_idempotency(
        request: Request, session: Session, run_id: str | None
    ) -> None:
        """Remove the reservation only if no run row was actually created."""
        if not run_id:
            return
        key = request.headers.get("Idempotency-Key")
        if not key:
            return
        try:
            if await app_container.storage.get_run(run_id) is None:
                await app_container.storage.delete_idempotency_record(
                    session.tenant_id, "run.create", key, expected_run_id=run_id
                )
        except Exception:
            logger.warning(
                "failed to clean up unused idempotency key for run %s",
                run_id,
                exc_info=True,
            )

    async def persist_lifecycle_event(event: StreamEvent) -> None:
        if event.event == "token.delta" or event.event in TERMINAL_RUN_EVENTS:
            return
        try:
            await app_container.storage.append_run_event(event)
        except Exception:
            logger.warning(
                "failed to persist run event %s for %s",
                event.event,
                event.run_id,
                exc_info=True,
            )

    async def claim_idempotency(
        request: Request, session: Session, req: CreateRunRequest
    ) -> tuple[str | None, RunState | None]:
        key = request.headers.get("Idempotency-Key")
        if not key:
            return None, None
        if len(key) > 200:
            raise HarnessError(
                "Idempotency-Key must be at most 200 characters",
                code="INVALID_IDEMPOTENCY_KEY",
            )
        scope = "run.create"
        request_hash = run_request_hash(req)
        for _attempt in range(3):
            existing = await app_container.storage.get_idempotency_record(
                session.tenant_id, scope, key
            )
            if existing is not None:
                resolved = await idempotent_run(existing, request_hash)
                if resolved is not None:
                    return None, resolved
                # The stale reservation was removed; try to claim it again.
                continue

            run_id = new_id("run")
            record = IdempotencyRecord(
                idempotency_key=key,
                tenant_id=session.tenant_id,
                scope=scope,
                request_hash=request_hash,
                run_id=run_id,
            )
            if await app_container.storage.create_idempotency_record(record):
                return run_id, None
        raise HarnessError(
            "Failed to claim idempotency key after concurrent retries",
            code="IDEMPOTENCY_ERROR",
        )

    async def idempotent_replay(
        run_state: RunState, tenant_id: str
    ) -> AsyncIterator[str]:
        METRICS.inc("harness_idempotency_replays_total", {"mode": "stream"})
        yield StreamEvent(
            event="run.started",
            run_id=run_state.run_id,
            step=0,
            data={
                "session_id": run_state.session_id,
                "model": run_state.model,
                "idempotent_replay": True,
            },
        ).to_sse()
        rendered = run_state
        if run_state.status == RunStatus.COMPLETED:
            # A StreamingResponse body runs after request middleware has reset
            # the contextual tenant; RLS-backed storage needs it here.
            with tenant_context(tenant_id):
                rendered = await app_container.runtime.render_run_state(run_state)
            yield StreamEvent(
                event="run.completed",
                run_id=run_state.run_id,
                step=run_state.current_step,
                data={
                    "output": rendered.final_output,
                    "usage": run_state.usage.to_dict(),
                    "idempotent_replay": True,
                },
            ).to_sse()
        elif run_state.status == RunStatus.CANCELLED:
            yield StreamEvent(
                event="run.cancelled",
                run_id=run_state.run_id,
                step=run_state.current_step,
                data={"reason": run_state.error_message, "idempotent_replay": True},
            ).to_sse()
        else:
            yield StreamEvent(
                event="run.failed",
                run_id=run_state.run_id,
                step=run_state.current_step,
                data={
                    "error_code": run_state.error_code,
                    "error_message": run_state.error_message,
                    "idempotent_replay": True,
                },
            ).to_sse()

    @app.middleware("http")
    async def api_key_guard(request: Request, call_next):
        settings = app_container.settings
        if not request.url.path.startswith("/v1"):
            return await call_next(request)
        required = (
            settings.auth_required or bool(settings.api_key) or jwt_verifier is not None
        )
        if not required:
            tenant = request_tenant(request)
            if tenant:
                with tenant_context(tenant):
                    limited = await rate_limit_response(tenant)
                    if limited is not None:
                        return limited
                    return await call_next(request)
            return await call_next(request)

        provided = request.headers.get("X-API-Key", "")
        principal: dict[str, Any] | None = None

        authorization = request.headers.get("Authorization", "")
        bearer = (
            authorization[7:].strip()
            if authorization.lower().startswith("bearer ")
            else ""
        )
        if jwt_verifier is not None and bearer:
            try:
                principal = jwt_verifier.verify(bearer)
            except JWTVerificationError:
                METRICS.inc(
                    "harness_auth_failures_total", {"method": "jwt"}
                )
                return JSONResponse(
                    status_code=401,
                    content={
                        "error": {
                            "code": "UNAUTHORIZED",
                            "message": "invalid bearer token",
                            "details": {},
                        }
                    },
                )

        if principal is None and provided:
            stored = await app_container.storage.get_api_key_by_hash(
                hash_api_key(provided)
            )
            if (
                stored is not None
                and stored.active
                and (stored.expires_at is None or stored.expires_at > utc_now())
            ):
                principal = {
                    "tenant_id": stored.tenant_id,
                    "user_id": None,
                    "roles": tuple(stored.roles),
                    "key_id": stored.key_id,
                    "auth_type": "api_key",
                    "legacy": False,
                }
                try:
                    await app_container.storage.touch_api_key(stored.key_id)
                except Exception:
                    pass

        if (
            principal is None
            and settings.api_key
            and provided
            and hmac.compare_digest(provided, settings.api_key)
        ):
            tenant = request.headers.get("X-Tenant-Id")
            if not tenant:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": {
                            "code": "TENANT_REQUIRED",
                            "message": "X-Tenant-Id header is required for the legacy global API key",
                            "details": {},
                        }
                    },
                )
            roles_header = request.headers.get("X-User-Roles")
            roles = (
                tuple(part.strip() for part in roles_header.split(",") if part.strip())
                if roles_header
                else ("user",)
            )
            principal = {
                "tenant_id": tenant,
                "user_id": None,
                "roles": roles,
                "key_id": "legacy",
                "auth_type": "legacy",
                "legacy": True,
            }

        if principal is None:
            return JSONResponse(
                status_code=401,
                content={
                    "error": {
                        "code": "UNAUTHORIZED",
                        "message": "invalid api key",
                        "details": {},
                    }
                },
            )

        tenant_header = request.headers.get("X-Tenant-Id")
        if tenant_header and tenant_header != principal["tenant_id"]:
            return JSONResponse(
                status_code=403,
                content={
                    "error": {
                        "code": "TENANT_MISMATCH",
                        "message": "X-Tenant-Id does not match the API key tenant",
                        "details": {},
                    }
                },
            )

        request.state.principal = principal
        with tenant_context(str(principal["tenant_id"])):
            limited = await rate_limit_response(str(principal["tenant_id"]))
            if limited is not None:
                return limited
            return await call_next(request)

    if app_container.otel_tracer is not None:
        from opentelemetry.propagate import extract
        from opentelemetry.trace import Status, StatusCode

        @app.middleware("http")
        async def otel_http_middleware(request: Request, call_next):
            parent_context = extract(dict(request.headers))
            with app_container.otel_tracer.start_as_current_span(
                f"{request.method} {request.url.path}",
                context=parent_context,
            ) as span:
                span.set_attribute("http.method", request.method)
                span.set_attribute("http.target", request.url.path)
                try:
                    response = await call_next(request)
                except Exception as exc:
                    span.record_exception(exc)
                    span.set_status(Status(StatusCode.ERROR, str(exc)))
                    raise
                span.set_attribute("http.status_code", response.status_code)
                if response.status_code >= 500:
                    span.set_status(Status(StatusCode.ERROR))
                return response

    @app.middleware("http")
    async def request_size_middleware(request: Request, call_next):
        if request.method in {"POST", "PUT", "PATCH"}:
            if request.headers.get("transfer-encoding"):
                return JSONResponse(
                    status_code=411,
                    content={
                        "error": {
                            "code": "LENGTH_REQUIRED",
                            "message": "chunked request bodies are not accepted; send Content-Length",
                            "details": {},
                        }
                    },
                )
            raw_length = request.headers.get("content-length")
            if not raw_length:
                return JSONResponse(
                    status_code=411,
                    content={
                        "error": {
                            "code": "LENGTH_REQUIRED",
                            "message": "Content-Length is required",
                            "details": {},
                        }
                    },
                )
            try:
                length = int(raw_length)
            except ValueError:
                length = 0
            if length > app_container.settings.max_request_bytes:
                return JSONResponse(
                    status_code=413,
                    content={
                        "error": {
                            "code": "REQUEST_TOO_LARGE",
                            "message": "request body exceeds HARNESS_MAX_REQUEST_BYTES",
                            "details": {"limit": app_container.settings.max_request_bytes},
                        }
                    },
                )
        return await call_next(request)

    @app.middleware("http")
    async def security_headers_middleware(request: Request, call_next):
        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        if request.url.path.startswith("/v1"):
            response.headers.setdefault("Cache-Control", "no-store")
            response.headers.setdefault("Pragma", "no-cache")
        return response

    @app.middleware("http")
    async def metrics_middleware(request: Request, call_next):
        started = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            # Unmatched paths must not become unbounded Prometheus labels.
            path = getattr(route, "path", None) or "__unmatched__"
            labels = {"method": request.method, "path": path}
            METRICS.inc(
                "harness_http_requests_total",
                {**labels, "status": str(status_code)},
            )
            METRICS.observe(
                "harness_http_request_duration_seconds",
                time.perf_counter() - started,
                labels,
            )

    @app.exception_handler(NotFoundError)
    async def _not_found_handler(_: Request, exc: NotFoundError) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    @app.exception_handler(ConcurrencyConflictError)
    async def _conflict_handler(_: Request, exc: ConcurrencyConflictError) -> JSONResponse:
        return JSONResponse(
            status_code=409,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    @app.exception_handler(GuardrailViolationError)
    async def _guardrail_handler(_: Request, exc: GuardrailViolationError) -> JSONResponse:
        return JSONResponse(
            status_code=403,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    @app.exception_handler(ApprovalForbiddenError)
    async def _approval_forbidden_handler(
        _: Request, exc: ApprovalForbiddenError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=403,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    @app.exception_handler(ApprovalSelfReviewError)
    async def _approval_self_review_handler(
        _: Request, exc: ApprovalSelfReviewError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=403,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    @app.exception_handler(ApprovalExpiredError)
    async def _approval_expired_handler(
        _: Request, exc: ApprovalExpiredError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=410,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    @app.exception_handler(TenantQuotaExceededError)
    async def _quota_handler(_: Request, exc: TenantQuotaExceededError) -> JSONResponse:
        headers = {"Retry-After": "60"} if isinstance(exc, TenantRateLimitError) else None
        return JSONResponse(
            status_code=429,
            headers=headers,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    @app.exception_handler(HarnessError)
    async def _harness_error_handler(_: Request, exc: HarnessError) -> JSONResponse:
        status_code = 400
        if isinstance(exc, AgentSpecNotFoundError):
            status_code = 404
        elif isinstance(exc, (AgentSpecRoleDeniedError, AgentSpecTenantDeniedError)):
            status_code = 403
        elif isinstance(exc, AgentSpecConflictError):
            status_code = 409
        return JSONResponse(
            status_code=status_code,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    # --- Health & Probes ---
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> dict[str, Any]:
        try:
            db_ok = await app_container.storage.healthcheck()
        except Exception:
            logger.warning("storage readiness check failed", exc_info=True)
            db_ok = False
        if not db_ok:
            raise HTTPException(status_code=503, detail="Storage backend not ready")
        return {
            "status": "ready",
            "storage": app_container.settings.storage_backend,
            "provider": app_container.settings.provider,
        }

    @app.get("/metrics")
    async def metrics() -> PlainTextResponse:
        return PlainTextResponse(
            METRICS.render_prometheus(),
            media_type="text/plain; version=0.0.4",
        )

    # --- Tools ---
    @app.get("/v1/auth/me")
    async def auth_me(request: Request) -> dict[str, Any]:
        principal = request_principal(request)
        if principal is None:
            raise HarnessError("not authenticated", code="UNAUTHORIZED")
        return {
            "tenant_id": principal.get("tenant_id"),
            "user_id": principal.get("user_id"),
            "roles": list(principal.get("roles", ())),
            "auth_type": principal.get("auth_type"),
            "key_id": principal.get("key_id"),
        }

    @app.get("/v1/tools")
    async def list_tools() -> dict[str, Any]:
        return {
            "tools": [spec.to_metadata_dict() for spec in app_container.tool_registry.list_specs()]
        }

    # --- Agents (discovery only; specs are registered via entry points) ---
    @app.get("/v1/agents")
    async def list_agents(request: Request) -> dict[str, Any]:
        registry = await app_container.agent_catalog.load()
        policy = await tenant_agent_policy(request_tenant(request))
        visible = [
            spec
            for spec in registry.list_specs()
            if policy.is_allowed(spec.agent_id, spec.version)
        ]
        latest: dict[str, str] = {}
        for spec in visible:
            latest[spec.agent_id] = spec.version
        return {
            "agents": [
                {
                    **spec.public_dict(),
                    "latest": latest.get(spec.agent_id) == spec.version,
                }
                for spec in visible
            ]
        }

    @app.get("/v1/agents/{agent_id}")
    async def get_agent(
        agent_id: str, request: Request, version: str | None = None
    ) -> dict[str, Any]:
        registry = await app_container.agent_catalog.load()
        policy = await tenant_agent_policy(request_tenant(request))
        visible = [
            spec
            for spec in registry.versions(agent_id)
            if policy.is_allowed(spec.agent_id, spec.version)
        ]
        if not visible:
            # Hide registered-but-not-granted agents from this tenant.
            raise AgentSpecNotFoundError(
                f"AgentSpec '{agent_id}' is not registered",
                details={"agent_id": agent_id},
            )
        latest = visible[-1].version
        if version is not None:
            spec = registry.get(agent_id, version)
            if not policy.is_allowed(spec.agent_id, spec.version):
                raise AgentSpecNotFoundError(
                    f"AgentSpec '{agent_id}@{version}' is not registered",
                    details={"agent_id": agent_id, "version": version},
                )
            return {
                "agent": {**spec.public_dict(), "latest": spec.version == latest},
                "latest_version": latest,
            }
        return {
            "agent_id": agent_id,
            "latest_version": latest,
            "versions": [
                {**spec.public_dict(), "latest": spec.version == latest}
                for spec in visible
            ],
        }

    # --- Admin Agent catalog (DB-published specs) ---
    @app.get("/v1/admin/agents")
    async def admin_list_agents(request: Request) -> dict[str, Any]:
        require_agent_admin(request)
        static_specs = app_container.agent_registry.list_specs()
        items = [
            {**spec.public_dict(), "status": "active", "source": "static"}
            for spec in static_specs
        ]
        static_keys = {(spec.agent_id, spec.version) for spec in static_specs}
        records = await app_container.storage.list_agent_specs(include_disabled=True)
        for record in records:
            if (record.spec.agent_id, record.spec.version) in static_keys:
                continue
            items.append({**record.public_dict(), "source": "db"})
        return {"agents": items}

    @app.post("/v1/admin/agents", status_code=201)
    async def publish_agent(
        req: PublishAgentRequest, request: Request
    ) -> dict[str, Any]:
        require_agent_admin(request)
        spec = AgentSpec.from_dict(req.spec)
        if app_container.agent_registry.contains(spec.agent_id, spec.version):
            raise AgentSpecConflictError(
                f"AgentSpec '{spec.agent_id}@{spec.version}' is defined by a static "
                "entry point",
                details={
                    "agent_id": spec.agent_id,
                    "version": spec.version,
                    "source": "static",
                },
            )
        principal = request_principal(request)
        created_by = "anonymous"
        if principal is not None:
            created_by = str(
                principal.get("user_id")
                or principal.get("key_id")
                or principal.get("auth_type")
                or "admin"
            )
        record = StoredAgentSpec(spec=spec, status="active", created_by=created_by)
        try:
            saved = await app_container.storage.create_agent_spec(record)
        except ConflictError as exc:
            raise AgentSpecConflictError(
                str(exc),
                details={"agent_id": spec.agent_id, "version": spec.version},
            ) from exc
        return {"agent": {**saved.public_dict(), "source": "db"}}

    async def set_agent_status(
        request: Request, agent_id: str, version: str, status: str
    ) -> dict[str, Any]:
        require_agent_admin(request)
        record = await app_container.storage.set_agent_spec_status(
            agent_id, version, status
        )
        if record is None:
            raise AgentSpecNotFoundError(
                f"AgentSpec '{agent_id}@{version}' is not in the DB catalog",
                details={"agent_id": agent_id, "version": version},
            )
        return {"agent": {**record.public_dict(), "source": "db"}}

    @app.post("/v1/admin/agents/{agent_id}/{version}/disable")
    async def disable_agent(
        agent_id: str, version: str, request: Request
    ) -> dict[str, Any]:
        return await set_agent_status(request, agent_id, version, "disabled")

    @app.post("/v1/admin/agents/{agent_id}/{version}/enable")
    async def enable_agent(
        agent_id: str, version: str, request: Request
    ) -> dict[str, Any]:
        return await set_agent_status(request, agent_id, version, "active")

    # --- Sessions ---
    @app.post("/v1/sessions", status_code=201)
    async def create_session(req: CreateSessionRequest, request: Request) -> dict[str, Any]:
        principal = request_principal(request)
        if principal is not None and principal.get("auth_type") == "jwt":
            user_id = str(principal["user_id"])
            user_roles = tuple(principal.get("roles", ()))
        elif principal is not None and not principal.get("legacy"):
            # DB API Key 的角色由密钥本身决定，忽略可伪造的 X-User-Roles
            user_id = request.headers.get("X-User-Id") or req.user_id
            user_roles = tuple(principal.get("roles", ()))
        else:
            roles_header = request.headers.get("X-User-Roles")
            user_id = request.headers.get("X-User-Id") or req.user_id
            user_roles = (
                tuple(part.strip() for part in roles_header.split(",") if part.strip())
                if roles_header
                else tuple(req.user_roles)
            )
        agent_id = req.agent_id
        agent_version = req.agent_version
        session_tenant = request_tenant(request) or req.tenant_id
        session_fields: dict[str, Any] = {
            "system_prompt": req.system_prompt,
            "allowed_tools": req.allowed_tools,
            "agent_id": None,
            "agent_version": None,
            "agent_spec": {},
            "agent_spec_hash": None,
        }
        title = req.title
        if agent_version and not agent_id:
            raise AgentSpecError("agent_version requires agent_id")
        if not agent_id and app_container.settings.require_agent_spec:
            raise AgentSpecError(
                "This deployment requires an AgentSpec binding for new sessions",
                code="AGENT_SPEC_REQUIRED",
            )
        if agent_id:
            registry = await app_container.agent_catalog.load()
            policy = await tenant_agent_policy(session_tenant)
            if agent_version is None:
                visible = policy.visible_versions(
                    agent_id, [spec.version for spec in registry.versions(agent_id)]
                )
                if visible:
                    agent_version = visible[-1]
            spec = registry.get(agent_id, agent_version)
            if not policy.is_allowed(spec.agent_id, spec.version):
                raise AgentSpecTenantDeniedError(
                    f"AgentSpec '{spec.agent_id}@{spec.version}' is not allowed for "
                    f"tenant '{session_tenant}'",
                    details={
                        "agent_id": spec.agent_id,
                        "version": spec.version,
                        "tenant_id": session_tenant,
                    },
                )
            resolved = resolve_agent_spec(
                spec,
                tool_registry=app_container.tool_registry,
                session_roles=user_roles,
                default_model=app_container.provider.default_model,
            )
            # Binding an AgentSpec: prompt/tools/model come from the pinned spec.
            session_fields = resolved.session_fields()
            title = title or spec.description or spec.agent_id

        session = Session(
            tenant_id=session_tenant,
            user_id=user_id,
            title=title,
            user_roles=user_roles,
            metadata=_sanitize_metadata(req.metadata, _RESERVED_SESSION_METADATA),
            **session_fields,
        )
        with tenant_context(session.tenant_id):
            created = await app_container.storage.create_session(session)
        return created.to_dict()

    @app.get("/v1/sessions")
    async def list_sessions(
        request: Request,
        tenant_id: str | None = None,
        user_id: str | None = None,
        limit: int = Query(50, ge=1, le=200),
    ) -> dict[str, Any]:
        principal = request_principal(request)
        if (
            principal is not None
            and principal.get("auth_type") == "jwt"
            and not principal_is_admin(principal)
        ):
            user_id = str(principal["user_id"])
        sessions = await app_container.storage.list_sessions(
            tenant_id=request_tenant(request) or tenant_id,
            user_id=user_id,
            limit=limit,
        )
        return {"sessions": [s.to_dict() for s in sessions]}

    @app.get("/v1/sessions/{session_id}/messages")
    async def list_session_messages(
        session_id: str,
        request: Request,
        limit: int = 50,
        before_seq: int | None = None,
    ) -> dict[str, Any]:
        await get_session_for_request(session_id, request)
        if limit < 1 or limit > 200:
            raise HarnessError("limit must be between 1 and 200", code="INVALID_ARGUMENTS")
        messages, has_more = await app_container.storage.list_messages_page(
            session_id, limit, before_seq, tenant_id=request_tenant(request)
        )
        next_before_seq = (
            messages[0].seq_no if has_more and messages and messages[0].seq_no else None
        )
        return {
            "messages": [message.to_dict() for message in messages],
            "has_more": has_more,
            "next_before_seq": next_before_seq,
        }

    @app.delete("/v1/sessions/{session_id}")
    async def delete_session(session_id: str, request: Request) -> dict[str, Any]:
        await get_session_for_request(session_id, request)
        deleted = await app_container.storage.delete_session(
            session_id, tenant_id=request_tenant(request)
        )
        if not deleted:
            raise NotFoundError(f"Session '{session_id}' not found")
        return {"session_id": session_id, "deleted": True}

    @app.get("/v1/sessions/{session_id}")
    async def get_session(
        session_id: str,
        request: Request,
        message_limit: int = Query(200, ge=1, le=2000),
    ) -> dict[str, Any]:
        session = await get_session_for_request(session_id, request)
        messages, has_more = await app_container.storage.list_messages_page(
            session_id,
            message_limit,
            tenant_id=request_tenant(request),
        )
        return {
            **session.to_dict(),
            "messages": [m.to_dict() for m in messages],
            "messages_has_more": has_more,
        }

    @app.get("/v1/sessions/{session_id}/agent")
    async def get_session_agent(session_id: str, request: Request) -> dict[str, Any]:
        """Return the pinned AgentSpec snapshot used by this session."""
        session = await get_session_for_request(session_id, request)
        if not session.agent_id:
            return {"session_id": session_id, "agent": None}
        snapshot = session.agent_spec or {}
        return {
            "session_id": session_id,
            "agent": {
                "agent_id": session.agent_id,
                "agent_version": session.agent_version,
                "agent_spec_hash": session.agent_spec_hash,
                "spec": snapshot.get("spec"),
                "resolved": snapshot.get("resolved"),
            },
        }

    # --- Runs ---
    @app.post("/v1/runs/async", status_code=202)
    async def enqueue_run(req: CreateRunRequest, request: Request) -> dict[str, Any]:
        session = await get_session_for_request(req.session_id, request)
        ensure_no_spec_override(session, req)
        app_container.runtime.validate_input(req.input)
        req = req.model_copy(
            update={"metadata": _sanitize_metadata(req.metadata, _RESERVED_RUN_METADATA)}
        )
        effective_roles = effective_session_roles(session, request)
        reserved_run_id, existing = await claim_idempotency(request, session, req)
        if existing is not None:
            rendered = await app_container.runtime.render_run_state(existing)
            return rendered.to_dict()
        try:
            app_container.runtime.check_session_roles(session, effective_roles)
            limit = await enforce_run_quota(session.tenant_id)
            run_state = await app_container.runtime.enqueue_run(
                session_id=req.session_id,
                user_input=req.input,
                model=req.model,
                temperature=req.temperature,
                metadata=req.metadata,
                run_id=reserved_run_id,
                roles=effective_roles,
                requester_subject=principal_subject(request_principal(request)),
                tenant_concurrency_limit=limit,
            )
        except Exception as exc:
            note_quota_rejection(exc, session.tenant_id)
            await cleanup_unused_idempotency(request, session, reserved_run_id)
            raise
        rendered = await app_container.runtime.render_run_state(run_state)
        return rendered.to_dict()

    @app.post("/v1/runs")
    async def create_run(req: CreateRunRequest, request: Request) -> dict[str, Any]:
        session = await get_session_for_request(req.session_id, request)
        ensure_no_spec_override(session, req)
        app_container.runtime.validate_input(req.input)
        req = req.model_copy(
            update={"metadata": _sanitize_metadata(req.metadata, _RESERVED_RUN_METADATA)}
        )
        effective_roles = effective_session_roles(session, request)
        reserved_run_id, existing = await claim_idempotency(request, session, req)
        if existing is not None:
            if existing.status not in {
                RunStatus.COMPLETED,
                RunStatus.FAILED,
                RunStatus.CANCELLED,
            }:
                raise ConcurrencyConflictError(
                    "Idempotency-Key is already in progress; retry after the run finishes"
                )
            METRICS.inc("harness_idempotency_replays_total", {"mode": "sync"})
            rendered = await app_container.runtime.render_run_state(existing)
            return rendered.to_dict()
        try:
            app_container.runtime.check_session_roles(session, effective_roles)
            limit = await enforce_run_quota(session.tenant_id)
            run_state = await app_container.runtime.run_and_return(
                session_id=req.session_id,
                user_input=req.input,
                model=req.model,
                temperature=req.temperature,
                metadata=req.metadata,
                run_id=reserved_run_id,
                roles=effective_roles,
                requester_subject=principal_subject(request_principal(request)),
                tenant_concurrency_limit=limit,
            )
        except Exception as exc:
            note_quota_rejection(exc, session.tenant_id)
            await cleanup_unused_idempotency(request, session, reserved_run_id)
            raise
        return run_state.to_dict()

    @app.post("/v1/runs/stream")
    async def stream_run(req: CreateRunRequest, request: Request) -> StreamingResponse:
        session = await get_session_for_request(req.session_id, request)
        ensure_no_spec_override(session, req)
        app_container.runtime.validate_input(req.input)
        req = req.model_copy(
            update={"metadata": _sanitize_metadata(req.metadata, _RESERVED_RUN_METADATA)}
        )
        effective_roles = effective_session_roles(session, request)
        reserved_run_id, existing = await claim_idempotency(request, session, req)
        if existing is not None:
            if existing.status not in {
                RunStatus.COMPLETED,
                RunStatus.FAILED,
                RunStatus.CANCELLED,
            }:
                raise ConcurrencyConflictError(
                    "Idempotency-Key is already in progress; retry after the run finishes"
                )
            return StreamingResponse(
                idempotent_replay(existing, session.tenant_id),
                media_type="text/event-stream",
                headers=_SSE_HEADERS,
            )
        try:
            app_container.runtime.check_session_roles(session, effective_roles)
            limit = await enforce_run_quota(session.tenant_id)
            # 准入必须在发送响应头之前完成：配额和 Session 串行的拒绝要作为
            # 正常的 HTTP 错误返回，而不是 200 之后断流。
            started = await app_container.runtime.start_run(
                session_id=req.session_id,
                user_input=req.input,
                model=req.model,
                temperature=req.temperature,
                metadata=req.metadata,
                run_id=reserved_run_id,
                roles=effective_roles,
                requester_subject=principal_subject(request_principal(request)),
                tenant_concurrency_limit=limit,
            )
        except Exception as exc:
            note_quota_rejection(exc, session.tenant_id)
            await cleanup_unused_idempotency(request, session, reserved_run_id)
            raise

        async def event_generator() -> AsyncIterator[str]:
            with tenant_context(session.tenant_id):
                try:
                    async with aclosing(
                        app_container.runtime.stream_started_run(started)
                    ) as events:
                        async for event in events:
                            yield event.to_sse()
                finally:
                    await cleanup_unused_idempotency(
                        request, session, reserved_run_id
                    )

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers=_SSE_HEADERS,
        )

    @app.get("/v1/runs/{run_id}")
    async def get_run(run_id: str, request: Request) -> dict[str, Any]:
        run_state = await get_run_for_request(run_id, request)
        rendered = await app_container.runtime.render_run_state(run_state)
        return rendered.to_dict()

    @app.post("/v1/runs/{run_id}/resume")
    async def resume_run(
        run_id: str, req: ResumeRunRequest, request: Request
    ) -> dict[str, Any]:
        run_state = await get_run_for_request(
            run_id, request, allow_approver=True
        )
        reviewer = req.reviewer
        if req.approved is not None:
            target_approval_id = req.approval_id or run_state.pending_approval_id
            if target_approval_id:
                approval = await app_container.storage.get_approval(
                    target_approval_id, tenant_id=request_tenant(request)
                )
                if approval is None or approval.run_id != run_id:
                    raise NotFoundError(
                        f"Approval '{target_approval_id}' not found for run '{run_id}'"
                    )
                # Only a pending decision needs review role/self-review checks.
                # Resuming an already-approved/rejected run may be done by its owner.
                if approval.status == ApprovalStatus.PENDING:
                    require_reviewer_role(request)
                    reviewer = resolve_reviewer(approval, request, req.reviewer)
        decision = (
            ApprovalDecision(
                approved=req.approved, reviewer=reviewer, comment=req.comment
            )
            if req.approved is not None
            else None
        )
        async for event in app_container.runtime.stream_resume_run(
            run_id=run_id,
            approval_id=req.approval_id,
            decision=decision,
            temperature=req.temperature,
        ):
            await persist_lifecycle_event(event)
        loaded = await app_container.storage.get_run(
            run_id, tenant_id=request_tenant(request)
        )
        if loaded is None:
            raise NotFoundError(f"Run '{run_id}' not found")
        rendered = await app_container.runtime.render_run_state(loaded)
        return rendered.to_dict()

    @app.post("/v1/runs/{run_id}/cancel", status_code=202)
    async def cancel_run(run_id: str, request: Request) -> dict[str, Any]:
        run_state = await get_run_for_request(run_id, request)
        if run_state.status in {
            RunStatus.COMPLETED,
            RunStatus.FAILED,
            RunStatus.CANCELLED,
        }:
            raise ConcurrencyConflictError(
                f"Run '{run_id}' is already terminal ({run_state.status.value})"
            )

        if (
            run_state.status == RunStatus.WAITING_APPROVAL
            and (run_state.execution_token or (run_state.resume_in_worker and run_state.lease_token))
        ):
            # A resume is already executing this run; let the engine observe the
            # sticky cancel flag and append its own tool placeholders.
            requested = await app_container.storage.request_run_cancel(run_id)
            if not requested:
                raise ConcurrencyConflictError(
                    f"Run '{run_id}' could not be cancelled"
                )
            latest = await app_container.storage.get_run(run_id)
            return (latest or run_state).to_dict()

        if run_state.status in {RunStatus.PENDING, RunStatus.WAITING_APPROVAL}:
            await app_container.runtime.append_cancelled_pending_tools(
                run_state, reason="cancelled by operator"
            )
            await app_container.storage.cancel_pending_approvals(run_id)
            run_state.status = RunStatus.CANCELLED
            run_state.cancel_requested = True
            run_state.cancelled_at = utc_now()
            run_state.completed_at = utc_now()
            run_state.error_code = "RUN_CANCELLED"
            run_state.error_message = "Run cancelled by operator"
            updated = await app_container.storage.update_run(
                run_state, expected_version=run_state.version
            )
            await persist_lifecycle_event(
                StreamEvent(
                    event="run.cancelled",
                    run_id=run_id,
                    step=updated.current_step,
                    data={"reason": "cancelled by operator"},
                )
            )
            return updated.to_dict()

        requested = await app_container.storage.request_run_cancel(run_id)
        if not requested:
            raise ConcurrencyConflictError(f"Run '{run_id}' could not be cancelled")
        latest = await app_container.storage.get_run(run_id)
        return (latest or run_state).to_dict()

    async def read_run_events(
        run_state: RunState, *, tenant_id: str | None, after_seq: int, limit: int,
    ) -> list[RunEvent]:
        storage = app_container.storage
        events = await storage.list_run_events(
            run_state.run_id, after_seq=after_seq, limit=limit, tenant_id=tenant_id
        )
        if (
            run_state.status in TERMINAL_RUN_STATUSES
            and len(events) < limit
            and not any(event.event in TERMINAL_RUN_EVENTS for event in events)
        ):
            # Bulk maintenance and old deployments may have finalized without
            # recording a terminal event. This insert is idempotent under the
            # same per-run lock used for regular events.
            terminal = await storage.append_run_event(run_state.terminal_event())
            cursor = events[-1].seq if events else after_seq
            if terminal.seq > cursor:
                events.extend(await storage.list_run_events(
                    run_state.run_id, after_seq=cursor, limit=limit - len(events),
                    tenant_id=tenant_id,
                ))
        if any(event.event == "run.completed" for event in events):
            if run_state.status not in TERMINAL_RUN_STATUSES:
                run_state = await storage.get_run(run_state.run_id, tenant_id=tenant_id) or run_state
            rendered = await app_container.runtime.render_run_state(run_state)
            events = [
                replace(event, data={**event.data, "output": rendered.final_output})
                if event.event == "run.completed" else event
                for event in events
            ]
        return events

    @app.get("/v1/runs/{run_id}/events")
    async def list_run_events(
        run_id: str,
        request: Request,
        after_seq: int = Query(0, ge=0),
        limit: int = Query(200, ge=1, le=1000),
    ) -> dict[str, Any]:
        run_state = await get_run_for_request(run_id, request)
        events = await read_run_events(
            run_state, tenant_id=request_tenant(request), after_seq=after_seq, limit=limit
        )
        status = next(
            (event.event.removeprefix("run.") for event in events if event.event in TERMINAL_RUN_EVENTS),
            run_state.status.value,
        )
        return {
            "run_id": run_id,
            "run_status": status,
            "events": [event.to_dict() for event in events],
        }

    @app.get("/v1/runs/{run_id}/events/stream")
    async def stream_run_events(
        run_id: str,
        request: Request,
        after_seq: int = Query(0, ge=0),
    ) -> StreamingResponse:
        run_state = await get_run_for_request(run_id, request)
        session = await app_container.storage.get_session(
            run_state.session_id, tenant_id=request_tenant(request)
        )
        if session is None:
            raise NotFoundError(f"Session '{run_state.session_id}' not found")
        tenant = session.tenant_id

        async def event_stream() -> AsyncIterator[str]:
            cursor = after_seq
            last_activity = time.monotonic()
            limit = 500
            while True:
                with tenant_context(tenant):
                    current = await app_container.storage.get_run(run_id, tenant_id=tenant)
                    if current is None:
                        return
                    events = await read_run_events(
                        current, tenant_id=tenant, after_seq=cursor, limit=limit
                    )
                for event in events:
                    cursor = event.seq
                    yield event.to_sse()
                    if event.event in TERMINAL_RUN_EVENTS:
                        return
                if len(events) == limit:
                    continue
                if current.status in TERMINAL_RUN_STATUSES:
                    return
                if events:
                    last_activity = time.monotonic()
                elif time.monotonic() - last_activity >= 15:
                    yield ": keep-alive\n\n"
                    last_activity = time.monotonic()
                await asyncio.sleep(0.5)

        return StreamingResponse(
            event_stream(),
            media_type="text/event-stream",
            headers=_SSE_HEADERS,
        )

    @app.get("/v1/runs/{run_id}/checkpoints")
    async def list_checkpoints(run_id: str, request: Request) -> dict[str, Any]:
        await get_run_for_request(run_id, request)
        ckpts = await app_container.storage.list_checkpoints(
            run_id, tenant_id=request_tenant(request)
        )
        return {"run_id": run_id, "checkpoints": [c.to_dict() for c in ckpts]}

    @app.get("/v1/runs/{run_id}/traces")
    async def list_traces(run_id: str, request: Request) -> dict[str, Any]:
        await get_run_for_request(run_id, request)
        spans = await app_container.storage.list_trace_spans(
            run_id, tenant_id=request_tenant(request)
        )
        return {"run_id": run_id, "spans": [s.to_dict() for s in spans]}

    # --- Approvals (HITL) ---
    @app.get("/v1/approvals")
    async def list_approvals(
        request: Request,
        run_id: str | None = None,
        limit: int = Query(100, ge=1, le=500),
    ) -> dict[str, Any]:
        tenant = request_tenant(request)
        if run_id is not None:
            await get_run_for_request(run_id, request, allow_approver=True)
        await app_container.storage.expire_pending_approvals(
            utc_now(),
            app_container.settings.runtime.approval_escalation_seconds,
            tenant_id=tenant,
        )
        items = await app_container.storage.list_approvals(
            run_id=run_id, tenant_id=tenant, limit=limit
        )
        tenant = request_tenant(request)
        if tenant:
            filtered = []
            for item in items:
                try:
                    await get_run_for_request(
                        item.run_id, request, allow_approver=True
                    )
                except NotFoundError:
                    continue
                filtered.append(item)
            items = filtered
        return {"approvals": [a.to_dict() for a in items]}

    @app.post("/v1/approvals/{approval_id}/decide")
    async def decide_approval(
        approval_id: str, req: DecideApprovalRequest, request: Request
    ) -> dict[str, Any]:
        await app_container.storage.expire_pending_approvals(
            utc_now(),
            app_container.settings.runtime.approval_escalation_seconds,
            tenant_id=request_tenant(request),
        )
        approval = await app_container.storage.get_approval(
            approval_id, tenant_id=request_tenant(request)
        )
        if approval is None:
            raise NotFoundError(f"Approval '{approval_id}' not found")
        if approval.status == ApprovalStatus.EXPIRED:
            raise ApprovalExpiredError(f"Approval '{approval_id}' has expired")
        await get_run_for_request(
            approval.run_id, request, allow_approver=True
        )
        require_reviewer_role(request)
        reviewer = resolve_reviewer(approval, request, req.reviewer)
        updated = await app_container.storage.decide_approval(
            approval_id,
            ApprovalDecision(
                approved=req.approved,
                reviewer=reviewer,
                comment=req.comment,
            ),
            resume_async=req.resume_async,
        )
        METRICS.inc(
            "harness_approvals_total", {"status": updated.status.value}
        )
        return updated.to_dict()

    @app.get("/v1/approvals/{approval_id}/preview")
    async def preview_approval(approval_id: str, request: Request) -> dict[str, Any]:
        approval = await app_container.storage.get_approval(
            approval_id, tenant_id=request_tenant(request)
        )
        if approval is None:
            raise NotFoundError(f"Approval '{approval_id}' not found")
        await get_run_for_request(
            approval.run_id, request, allow_approver=True
        )
        arguments = await app_container.runtime.preview_approval_arguments(approval_id)
        return {"approval_id": approval_id, "arguments": arguments}

    if app_container.settings.cors_origins:
        # Added last so Starlette places CORSMiddleware outermost; otherwise an
        # auth 401/413 response would not carry CORS headers for browser clients.
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(app_container.settings.cors_origins),
            allow_credentials=False,
            allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
            allow_headers=[
                "Authorization",
                "X-API-Key",
                "X-Tenant-Id",
                "X-User-Id",
                "X-User-Roles",
                "Idempotency-Key",
                "Content-Type",
            ],
            expose_headers=["Retry-After"],
        )
    return app
