"""Run a registered JSON tool image without loading its code into Harness."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import uuid
from typing import Any

from agent_harness.tools.base import ToolContext

logger = logging.getLogger(__name__)
IMAGE_REFERENCE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._/:@-]{0,254}")
IMAGE_ID = re.compile(r"sha256:[a-f0-9]{64}")
MAX_MESSAGE_BYTES = 256 * 1024


class SandboxError(RuntimeError):
    """An error safe to report without Docker diagnostics or tool stderr."""


class DockerToolRunner:
    def __init__(self) -> None:
        self._slots = asyncio.Semaphore(4)

    async def execute(
        self, image: str, arguments: dict[str, Any], context: ToolContext | None
    ) -> Any:
        identity = None if context is None else {
            "session_id": context.session_id,
            "run_id": context.run_id,
            "tenant_id": context.tenant_id,
            "user_id": context.user_id,
            "roles": context.roles,
            "idempotency_key": context.idempotency_key,
        }
        try:
            request = json.dumps(
                {"arguments": arguments, "context": identity}, ensure_ascii=False, allow_nan=False
            ).encode()
        except (ValueError, TypeError, UnicodeError) as exc:
            raise SandboxError("Sandbox request is not valid JSON") from exc
        if len(request) > MAX_MESSAGE_BYTES:
            raise SandboxError("Sandbox request exceeds the byte limit")

        async with self._slots:
            inspected = await self._docker(
                "image", "inspect", "--format", "{{json .Id}} {{json (index .Config \"Volumes\")}}",
                "--", image,
            )
            image_id, _, volumes = inspected.decode().strip().partition(" ")
            resolved = json.loads(image_id)
            if not isinstance(resolved, str) or not IMAGE_ID.fullmatch(resolved) or json.loads(volumes):
                raise SandboxError("Sandbox requires a local image without declared volumes")

            name = f"harness-tool-{uuid.uuid4().hex}"
            try:
                # The create command may outlive the first cancellation request.
                # Settle it before removal so it cannot race cleanup.
                create = asyncio.create_task(self._docker(
                    "create", "--name", name, "--label", "agent-harness.tool-sandbox=true",
                    "--pull=never", "--interactive", "--network=none", "--read-only",
                    "--user=65532:65532", "--cap-drop=ALL",
                    "--security-opt=no-new-privileges:true", "--ipc=none",
                    "--pids-limit=32", "--cpus=0.5", "--memory=128m", "--memory-swap=128m",
                    "--log-driver=none", "--no-healthcheck",
                    "--env=HTTP_PROXY=", "--env=HTTPS_PROXY=", "--env=FTP_PROXY=",
                    "--env=NO_PROXY=", "--env=ALL_PROXY=",
                    "--env=http_proxy=", "--env=https_proxy=", "--env=ftp_proxy=",
                    "--env=no_proxy=", "--env=all_proxy=",
                    "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=16777216,mode=1777", resolved,
                ))
                try:
                    await asyncio.shield(create)
                except asyncio.CancelledError:
                    await asyncio.gather(create, return_exceptions=True)
                    raise
                response = await self._docker("start", "-ai", name, stdin=request)
                try:
                    payload = json.loads(response)
                except (ValueError, RecursionError) as exc:
                    raise SandboxError("Sandbox returned invalid JSON") from exc
                if not isinstance(payload, dict) or set(payload) != {"result"}:
                    raise SandboxError("Sandbox response must contain exactly one result field")
                try:
                    json.dumps(payload, allow_nan=False)
                except (ValueError, RecursionError) as exc:
                    raise SandboxError("Sandbox returned a non-JSON value") from exc
                return payload["result"]
            finally:
                cleanup = asyncio.create_task(self._remove(name))
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    await cleanup
                    raise

    async def _remove(self, name: str) -> None:
        try:
            await self._docker("rm", "--force", "--volumes", name)
        except SandboxError:
            logger.warning("Could not confirm cleanup of sandbox container %s", name)

    async def _docker(self, *args: str, stdin: bytes | None = None) -> bytes:
        # Attached execution uses the tool/run timeout. The daemon operations
        # have their own bound, including create and cleanup during cancellation.
        timeout = None if args[0] == "start" else 5.0
        try:
            async with asyncio.timeout(timeout):
                proc = await asyncio.create_subprocess_exec(
                    "docker", *args,
                    stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                writer = None
                try:
                    if stdin is not None:
                        writer = asyncio.create_task(self._send(proc.stdin, stdin))
                    output = bytearray()
                    while chunk := await proc.stdout.read(8192):
                        output.extend(chunk)
                        if len(output) > MAX_MESSAGE_BYTES:
                            raise SandboxError("Sandbox response exceeds the byte limit")
                    if writer is not None:
                        await writer
                    if await proc.wait():
                        raise SandboxError(f"Docker sandbox {args[0]} failed")
                    return bytes(output)
                finally:
                    if writer is not None:
                        writer.cancel()
                        await asyncio.gather(writer, return_exceptions=True)
                    if proc.returncode is None:
                        try:
                            proc.kill()
                        except ProcessLookupError:
                            pass
                        await proc.communicate()
        except (OSError, TimeoutError) as exc:
            raise SandboxError(f"Docker sandbox {args[0]} unavailable") from exc

    @staticmethod
    async def _send(writer: asyncio.StreamWriter, payload: bytes) -> None:
        try:
            writer.write(payload)
            await writer.drain()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            writer.close()
