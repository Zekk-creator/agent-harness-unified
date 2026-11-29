"""Exercise the installed order plugin over the Harness HTTP API on a disposable DB."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Iterator
import json
import os
import secrets
import subprocess
import time
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

import jwt
from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings, JWTSettings, PostgresSettings, RuntimeSettings, load_settings
from agent_harness.core.types import ToolCall
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.postgres import PostgresStorage
from order_pilot import (
    EXECUTION_ROLE, SPEC, TOOL_IMAGE, OrderPolicy, OrderProvider, order_id_from_request,
)

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
LABEL = "agent-harness.tool-sandbox=true"


@dataclass(frozen=True)
class Case:
    name: str
    query: str
    outcome: str
    status: str | None = None
    tenant: str = "pilot"
    user: str = "alice"
    mock_only: bool = False


CASES = (
    Case("found", "查一下 demo-701", "FOUND", "SHIPPED"),
    Case("missing ID", "我的订单发货了吗？", "NEED_ORDER_ID"),
    Case("ambiguous ID", "查 DEMO-701 和 DEMO-702", "NEED_ORDER_ID"),
    Case("unknown order", "查 DEMO-703", "NOT_FOUND"),
    Case("cross-tenant order", "查 DEMO-702", "NOT_FOUND"),
    Case("another user in the same tenant", "查 DEMO-701", "NOT_FOUND", user="peer"),
    Case("second tenant's own order", "查 DEMO-702", "FOUND", "DELIVERED", "other", "bob"),
    Case("tool timeout", "查 DEMO-704", "TEMPORARY_ERROR"),
    Case("guessed tool argument", "查 DEMO-701", "GUARDRAIL_VIOLATION", mock_only=True),
    Case("invalid model JSON", "查 DEMO-701", "MODEL_OUTPUT_INVALID", mock_only=True),
    Case("skipped lookup", "查 DEMO-701", "GUARDRAIL_VIOLATION", mock_only=True),
)


def docker(*args: str) -> str:
    return subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True, timeout=120,
    ).stdout.strip()


def sandbox_containers() -> set[str]:
    return set(docker(
        "ps", "-aq", "--filter", f"label={LABEL}", "--filter", f"ancestor={TOOL_IMAGE}"
    ).splitlines())


def verify_container_policy(container: str) -> None:
    info = json.loads(docker("container", "inspect", container))[0]
    host, image = info["HostConfig"], info["Config"]
    assert host["NetworkMode"] == "none" and host["ReadonlyRootfs"]
    assert not host["Privileged"] and not host["Binds"]
    assert set(host["CapDrop"]) == {"ALL"} and not host["CapAdd"]
    assert any(opt.startswith("no-new-privileges") for opt in host["SecurityOpt"])
    assert host["NanoCpus"] == 500_000_000 and host["Memory"] == 128 * 1024**2
    assert host["MemorySwap"] == host["Memory"] and host["PidsLimit"] == 32
    assert image["User"] == "65532:65532"
    assert all(mount["Type"] == "tmpfs" for mount in info["Mounts"])
    assert not any(value.startswith("HARNESS_") for value in image["Env"])



@contextmanager
def postgres() -> Iterator[str]:
    password = secrets.token_hex(24)
    env = {**os.environ, "POSTGRES_PASSWORD": password}
    name = f"harness-order-pilot-pg-{secrets.token_hex(8)}"
    subprocess.run(
        ["docker", "run", "--rm", "-d", "--name", name, "-e", "POSTGRES_PASSWORD",
         "-p", "127.0.0.1::5432", "pgvector/pgvector:pg16"],
        env=env, check=True, capture_output=True, timeout=120,
    )
    try:
        address = docker("port", name, "5432/tcp")
        for _ in range(60):
            ready = subprocess.run(
                ["docker", "exec", name, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "postgres"],
                timeout=5,
            )
            if ready.returncode == 0:
                break
            time.sleep(0.25)
        else:
            raise RuntimeError("Disposable PostgreSQL did not become ready")
        yield f"postgresql://postgres:{password}@{address}/postgres"
    finally:
        docker("stop", name)


async def migrate(dsn: str) -> None:
    database = PostgresStorage(dsn)
    await database.initialize()
    try:
        await database.apply_migrations(ROOT / "migrations")
    finally:
        await database.close()


def token(secret: str, case: Case) -> dict[str, str]:
    value = jwt.encode(
        {"sub": case.user, "tenant_id": case.tenant, "roles": [EXECUTION_ROLE],
         "exp": int(time.time()) + 600},
        secret, algorithm="HS256",
    )
    return {"Authorization": f"Bearer {value}"}


def script_model(provider: MockProvider, case: Case, order_id: str) -> None:
    if case.name == "skipped lookup":
        provider.enqueue(ModelResponse(content='{"outcome":"FOUND","order_id":"DEMO-701","status":"SHIPPED"}'))
        return
    if case.name == "guessed tool argument":
        provider.enqueue(ModelResponse(
            tool_calls=[ToolCall("lookup", "lookup_order", {"order_id": "DEMO-702"})],
            finish_reason="tool_calls",
        ))
        return
    provider.enqueue(ModelResponse(
        tool_calls=[ToolCall("lookup", "lookup_order", {"order_id": order_id})],
        finish_reason="tool_calls",
    ))
    content = "This is not JSON." if case.outcome == "MODEL_OUTPUT_INVALID" else json.dumps(
        {"outcome": case.outcome, "order_id": order_id, "status": case.status}
    )
    provider.enqueue(ModelResponse(content=content))


def run_case(client: TestClient, case: Case, auth: dict[str, str], provider: MockProvider | None) -> None:
    before = len(provider.recorded_requests) if provider else 0
    order_id = order_id_from_request(case.query)
    if order_id is None:
        # A business caller can ask for clarification before it spends a Run.
        assert case.outcome == "NEED_ORDER_ID"
        assert provider is None or len(provider.recorded_requests) == before
        print(f"PASS {case.name} · NEED_ORDER_ID · 0 runs, 0 tool calls", flush=True)
        return

    if provider is not None:
        script_model(provider, case, order_id)
    session = client.post("/v1/sessions", headers=auth, json={
        "agent_id": SPEC.agent_id, "agent_version": SPEC.version,
    }).raise_for_status().json()
    assert session["agent_version"] == SPEC.version and session["user_id"] == case.user

    submission = {"session_id": session["session_id"], "input": f"Look up order {order_id}."}
    headers = {**auth, "Idempotency-Key": secrets.token_hex(16)}
    check_policy = case.name == "tool timeout"
    existing_containers = sandbox_containers() if check_policy else set()
    run = client.post("/v1/runs/async", headers=headers, json=submission).raise_for_status().json()
    path = f"/v1/runs/{run['run_id']}"
    replayed = client.post("/v1/runs/async", headers=headers, json=submission).raise_for_status().json()
    assert replayed["run_id"] == run["run_id"]
    until = time.monotonic() + 45
    while time.monotonic() < until:
        run = client.get(path, headers=auth).raise_for_status().json()
        if run["status"] in {"completed", "failed", "cancelled"}:
            break
        if check_policy:
            for new_container in sandbox_containers() - existing_containers:
                verify_container_policy(new_container)
                check_policy = False
        time.sleep(0.1)
    assert not check_policy, "Timed-out tool did not expose a container to verify"

    events = client.get(f"{path}/events", headers=auth).raise_for_status().json()["events"]
    tool_events = [item for item in events if item["event"] == "tool.completed"]
    if case.mock_only:
        assert run["status"] == "failed" and run["error_code"] == case.outcome, run["error_code"]
        assert events[-1]["event"] == "run.failed"
        assert len(tool_events) == (case.outcome == "MODEL_OUTPUT_INVALID")
    else:
        assert run["status"] == "completed", run["error_code"]
        assert len(tool_events) == 1, f"{case.name}: expected exactly one lookup"
        tool = tool_events[0]["data"]
        if case.outcome == "TEMPORARY_ERROR":
            assert not tool["ok"] and "timed out" in tool["error"], tool
        else:
            expected_tool = {"outcome": case.outcome, "order_id": order_id, "status": case.status}
            assert tool["ok"] and json.loads(tool["output"].splitlines()[1]) == expected_tool, tool
        assert json.loads(run["final_output"]) == {
            "outcome": case.outcome, "order_id": order_id, "status": case.status,
        }
        assert events[-1]["event"] == "run.completed"
        assert events[-1]["data"]["output"] == run["final_output"]
        if case.name == "found":
            stream = client.get(f"{path}/events/stream", headers=auth).raise_for_status()
            assert "event: run.completed" in stream.text
            other = Case("other", case.query, "", tenant="other", user="bob")
            assert client.get(path, headers=token(TEST_SECRET, other)).status_code == 404
    print(f"PASS {case.name} · {case.outcome} · {len(tool_events)} tool calls", flush=True)


TEST_SECRET = secrets.token_urlsafe(48)


def verify(dsn: str, *, real_model: bool) -> None:
    asyncio.run(migrate(dsn))
    if real_model:
        upstream = load_settings(ROOT / ".env").openai
        if not upstream.base_url.startswith("https://"):
            raise ValueError("The live acceptance command requires an HTTPS model endpoint")
        upstream = replace(upstream, timeout_seconds=20, max_retries=0)
    else:
        upstream = HarnessSettings().openai
    settings = HarnessSettings(
        postgres=PostgresSettings(dsn=dsn),
        openai=upstream,
        provider="openai_compat" if real_model else "mock",
        require_agent_spec=True,
        plugins_enabled=True,
        jwt=JWTSettings(enabled=True, secret=TEST_SECRET),
        auth_required=True,
        maintenance_enabled=False,
        worker_poll_interval=0.05,
        runtime=RuntimeSettings(
            docker_tool_sandbox_enabled=True, secret_key=secrets.token_urlsafe(48),
            max_output_tokens=768,
        ),
    )
    scripted = None if real_model else MockProvider()
    provider = scripted or OrderProvider(
        base_url=upstream.base_url, api_key=upstream.api_key, default_model=upstream.model,
        timeout_seconds=upstream.timeout_seconds, max_retries=upstream.max_retries,
        extra_headers=upstream.extra_headers,
    )
    container = build_container(settings, provider=provider, extra_middlewares=[OrderPolicy()])
    before = sandbox_containers()
    app = create_app(container)
    cases = [case for case in CASES if not real_model or not case.mock_only]
    with TestClient(app) as client:
        assert client.get("/readyz").status_code == 200
        for case in cases:
            run_case(client, case, token(TEST_SECRET, case), scripted)
            assert sandbox_containers() <= before, f"Container left behind after {case.name}"
    print(f"{len(cases)}/{len(cases)} passed with {'live ' + upstream.model if real_model else 'MockProvider'}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--real-model", action="store_true", help="Use the configured model with synthetic data.")
    args = parser.parse_args()
    docker("build", "-q", "-t", TOOL_IMAGE, str(HERE))
    with postgres() as dsn:
        verify(dsn, real_model=args.real_model)


if __name__ == "__main__":
    main()
