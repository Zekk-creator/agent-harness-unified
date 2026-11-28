"""FastAPI HTTP and SSE application for Agent Harness."""

from __future__ import annotations

from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from agent_harness.core.errors import (
    ConcurrencyConflictError,
    GuardrailViolationError,
    HarnessError,
    NotFoundError,
)
from agent_harness.core.types import ApprovalDecision, Session
from agent_harness.server.deps import HarnessContainer, build_container
from agent_harness.server.schemas import (
    CreateRunRequest,
    CreateSessionRequest,
    DecideApprovalRequest,
    ResumeRunRequest,
)


def create_app(container: HarnessContainer | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    app = FastAPI(
        title="Agent Harness Runtime API",
        version="0.1.0",
        description="Application-level AI Agent Runtime with OpenAI-compatible protocol and PostgreSQL persistence.",
    )
    app_container = container or build_container()
    app.state.container = app_container

    @app.on_event("startup")
    async def _startup() -> None:
        await app_container.startup()

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        await app_container.shutdown()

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

    @app.exception_handler(HarnessError)
    async def _harness_error_handler(_: Request, exc: HarnessError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content={"error": {"code": exc.code, "message": exc.message, "details": exc.details}},
        )

    # --- Health & Probes ---
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> dict[str, Any]:
        db_ok = await app_container.storage.healthcheck()
        if not db_ok:
            raise HTTPException(status_code=503, detail="Storage backend not ready")
        return {
            "status": "ready",
            "storage": app_container.settings.storage_backend,
            "provider": app_container.settings.provider,
        }

    # --- Tools ---
    @app.get("/v1/tools")
    async def list_tools() -> dict[str, Any]:
        return {
            "tools": [spec.to_metadata_dict() for spec in app_container.tool_registry.list_specs()]
        }

    # --- Sessions ---
    @app.post("/v1/sessions", status_code=201)
    async def create_session(req: CreateSessionRequest) -> dict[str, Any]:
        session = Session(
            tenant_id=req.tenant_id,
            user_id=req.user_id,
            title=req.title,
            system_prompt=req.system_prompt,
            allowed_tools=req.allowed_tools,
            user_roles=tuple(req.user_roles),
            metadata=req.metadata,
        )
        created = await app_container.storage.create_session(session)
        return created.to_dict()

    @app.get("/v1/sessions")
    async def list_sessions(
        tenant_id: str | None = None, user_id: str | None = None, limit: int = 50
    ) -> dict[str, Any]:
        sessions = await app_container.storage.list_sessions(
            tenant_id=tenant_id, user_id=user_id, limit=limit
        )
        return {"sessions": [s.to_dict() for s in sessions]}

    @app.get("/v1/sessions/{session_id}")
    async def get_session(session_id: str) -> dict[str, Any]:
        session = await app_container.storage.get_session(session_id)
        if session is None:
            raise NotFoundError(f"Session '{session_id}' not found")
        messages = await app_container.storage.list_messages(session_id)
        return {**session.to_dict(), "messages": [m.to_dict() for m in messages]}

    # --- Runs ---
    @app.post("/v1/runs")
    async def create_run(req: CreateRunRequest) -> dict[str, Any]:
        run_state = await app_container.runtime.run_and_return(
            session_id=req.session_id,
            user_input=req.input,
            model=req.model,
            temperature=req.temperature,
            metadata=req.metadata,
        )
        return run_state.to_dict()

    @app.post("/v1/runs/stream")
    async def stream_run(req: CreateRunRequest) -> StreamingResponse:
        async def event_generator() -> AsyncIterator[str]:
            async for event in app_container.runtime.stream_run(
                session_id=req.session_id,
                user_input=req.input,
                model=req.model,
                temperature=req.temperature,
                metadata=req.metadata,
            ):
                yield event.to_sse()

        return StreamingResponse(event_generator(), media_type="text/event-stream")

    @app.get("/v1/runs/{run_id}")
    async def get_run(run_id: str) -> dict[str, Any]:
        run_state = await app_container.storage.get_run(run_id)
        if run_state is None:
            raise NotFoundError(f"Run '{run_id}' not found")
        return run_state.to_dict()

    @app.post("/v1/runs/{run_id}/resume")
    async def resume_run(run_id: str, req: ResumeRunRequest) -> dict[str, Any]:
        decision = (
            ApprovalDecision(
                approved=req.approved, reviewer=req.reviewer, comment=req.comment
            )
            if req.approved is not None
            else None
        )
        run_state = await app_container.runtime.resume_run(
            run_id=run_id,
            approval_id=req.approval_id,
            decision=decision,
            temperature=req.temperature,
        )
        return run_state.to_dict()

    @app.get("/v1/runs/{run_id}/checkpoints")
    async def list_checkpoints(run_id: str) -> dict[str, Any]:
        ckpts = await app_container.storage.list_checkpoints(run_id)
        return {"run_id": run_id, "checkpoints": [c.to_dict() for c in ckpts]}

    @app.get("/v1/runs/{run_id}/traces")
    async def list_traces(run_id: str) -> dict[str, Any]:
        spans = await app_container.storage.list_trace_spans(run_id)
        return {"run_id": run_id, "spans": [s.to_dict() for s in spans]}

    # --- Approvals (HITL) ---
    @app.get("/v1/approvals")
    async def list_approvals(run_id: str | None = None) -> dict[str, Any]:
        items = await app_container.storage.list_approvals(run_id=run_id)
        return {"approvals": [a.to_dict() for a in items]}

    @app.post("/v1/approvals/{approval_id}/decide")
    async def decide_approval(approval_id: str, req: DecideApprovalRequest) -> dict[str, Any]:
        updated = await app_container.storage.decide_approval(
            approval_id,
            ApprovalDecision(
                approved=req.approved,
                reviewer=req.reviewer,
                comment=req.comment,
            ),
        )
        return updated.to_dict()

    @app.get("/v1/approvals/{approval_id}/preview")
    async def preview_approval(approval_id: str) -> dict[str, Any]:
        arguments = await app_container.runtime.preview_approval_arguments(approval_id)
        return {"approval_id": approval_id, "arguments": arguments}

    return app
