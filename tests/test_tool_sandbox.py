"""Sandbox registration, isolation contract, and timeout cleanup regressions."""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, patch

import pytest

from agent_harness import ToolCall, ToolContext, ToolRegistry, ToolSpec
from agent_harness.core.pii import PIIVault
from agent_harness.tools.registry import ToolExecutor
from agent_harness.tools.sandbox import DockerToolRunner, SandboxError

IMAGE = "test-tool:local"
IMAGE_ID = "sha256:" + "a" * 64


def isolated_tool() -> ToolSpec:
    return ToolSpec(
        "lookup", "Read a value.", sandbox_image=IMAGE, required_roles=("reader",),
        max_retries=0, parameters_schema={
            "type": "object", "properties": {"value": {"type": "integer"}},
            "required": ["value"], "additionalProperties": False,
        },
    )


@pytest.mark.asyncio
async def test_isolated_tool_uses_existing_validation_and_permission_gates():
    registry = ToolRegistry()
    registry.register(isolated_tool())
    executor = ToolExecutor(registry, sandbox_enabled=True)
    with patch.object(DockerToolRunner, "execute", new_callable=AsyncMock) as run:
        denied = await executor.execute(ToolCall("c", "lookup", {"value": 1}))
        context = ToolContext(roles=("reader",))
        invalid = await executor.execute(ToolCall("c", "lookup", {"value": "bad"}), context=context)
        assert denied.error == "FORBIDDEN"
        assert invalid.error == "INVALID_ARGUMENTS"
        run.assert_not_awaited()

        run.return_value = {"value": 1}
        result = await executor.execute(ToolCall("c", "lookup", {"value": 1}), context=context)
        assert result.ok and json.loads(result.output) == {"value": 1}
        run.assert_awaited_once_with(IMAGE, {"value": 1}, context)


@pytest.mark.asyncio
async def test_sandbox_disabled_fails_closed():
    with patch.object(DockerToolRunner, "execute", new_callable=AsyncMock) as run:
        registry = ToolRegistry()
        registry.register(isolated_tool())
        result = await ToolExecutor(registry).execute(
            ToolCall("c", "lookup", {"value": 1}), context=ToolContext(roles=("reader",))
        )
        assert not result.ok and "sandbox is disabled" in result.output
        run.assert_not_awaited()


@pytest.mark.asyncio
async def test_docker_uses_fixed_limits_and_scoped_context_and_cleans_up():
    runner = DockerToolRunner()
    result = b'{"result":{"value":1}}'
    calls = AsyncMock(side_effect=[f'"{IMAGE_ID}" null'.encode(), b"id", result, b""])
    context = ToolContext(tenant_id="tenant", user_id="viewer", pii_vault=PIIVault())
    with patch.object(runner, "_docker", calls):
        assert await runner.execute(IMAGE, {"value": 1}, context) == {"value": 1}
    inspect, create, start, remove = calls.await_args_list
    assert inspect.args[-1] == IMAGE
    assert create.args[-1] == IMAGE_ID
    assert {
        "--pull=never", "--network=none", "--read-only", "--user=65532:65532",
        "--cap-drop=ALL", "--security-opt=no-new-privileges:true", "--memory=128m",
        "--pids-limit=32", "--cpus=0.5",
    } <= set(create.args)
    name = create.args[create.args.index("--name") + 1]
    assert start.args == ("start", "-ai", name)
    assert remove.args == ("rm", "--force", "--volumes", name)
    request = json.loads(start.kwargs["stdin"])
    assert request["arguments"] == {"value": 1}
    assert request["context"]["tenant_id"] == "tenant"
    assert request["context"]["user_id"] == "viewer"
    assert set(request["context"]) == {
        "tenant_id", "user_id", "roles", "run_id", "session_id", "idempotency_key",
    }


@pytest.mark.asyncio
async def test_declared_image_volume_is_rejected_before_create():
    runner = DockerToolRunner()
    calls = AsyncMock(return_value=f'"{IMAGE_ID}" {{"/data":{{}}}}'.encode())
    with patch.object(runner, "_docker", calls):
        with pytest.raises(SandboxError, match="without declared volumes"):
            await runner.execute(IMAGE, {}, None)
    assert calls.await_count == 1


@pytest.mark.asyncio
async def test_cancellation_waits_for_create_before_removing_container():
    runner = DockerToolRunner()
    creating = asyncio.Event()
    finish_create = asyncio.Event()
    operations = []

    async def docker(operation, *args, **kwargs):
        if operation == "image":
            return f'"{IMAGE_ID}" null'.encode()
        if operation == "create":
            creating.set()
            await finish_create.wait()
        operations.append(operation)
        return b""

    with patch.object(runner, "_docker", docker):
        task = asyncio.create_task(runner.execute(IMAGE, {}, None))
        await asyncio.wait_for(creating.wait(), timeout=1)
        task.cancel()
        finish_create.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)
    assert operations == ["create", "rm"]
