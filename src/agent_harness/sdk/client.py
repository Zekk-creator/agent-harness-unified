"""Synchronous Python client for the Agent Harness HTTP/SSE API."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import httpx


class HarnessAPIError(Exception):
    def __init__(
        self,
        status_code: int,
        message: str,
        *,
        code: str = "API_ERROR",
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.details = details or {}


class HarnessClient:
    def __init__(
        self,
        base_url: str,
        *,
        api_key: str | None = None,
        tenant_id: str | None = None,
        user_id: str | None = None,
        user_roles: tuple[str, ...] | None = None,
        bearer_token: str | None = None,
        timeout: float = 60.0,
        client: httpx.Client | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.tenant_id = tenant_id
        self.user_id = user_id
        self.user_roles = user_roles
        self.bearer_token = bearer_token
        self._client = client or httpx.Client(timeout=timeout)
        self._owns_client = client is None

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> "HarnessClient":
        return self

    def __exit__(self, *_args) -> None:
        self.close()

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers: dict[str, str] = {"Accept": "application/json"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        if self.tenant_id:
            headers["X-Tenant-Id"] = self.tenant_id
        if self.user_id:
            headers["X-User-Id"] = self.user_id
        if self.user_roles:
            headers["X-User-Roles"] = ",".join(self.user_roles)
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        if extra:
            headers.update(extra)
        return headers

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        response = self._client.request(
            method, f"{self.base_url}{path}", headers=self._headers(kwargs.pop("headers", None)), **kwargs
        )
        if response.status_code >= 400:
            try:
                body = response.json()
                error = body.get("error", {})
            except Exception:
                error = {}
            raise HarnessAPIError(
                response.status_code,
                error.get("message") or response.text or "request failed",
                code=error.get("code", "API_ERROR"),
                details=error.get("details") or {},
            )
        if response.status_code == 204 or not response.content:
            return {}
        return response.json()

    # --- Sessions ---
    def create_session(
        self,
        *,
        title: str = "",
        system_prompt: str | None = None,
        allowed_tools: list[str] | None = None,
        user_roles: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        agent_id: str | None = None,
        agent_version: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"title": title}
        if system_prompt is not None:
            payload["system_prompt"] = system_prompt
        if allowed_tools is not None:
            payload["allowed_tools"] = allowed_tools
        if user_roles is not None:
            payload["user_roles"] = user_roles
        if metadata is not None:
            payload["metadata"] = metadata
        if agent_id is not None:
            payload["agent_id"] = agent_id
        if agent_version is not None:
            payload["agent_version"] = agent_version
        return self._request("POST", "/v1/sessions", json=payload)

    def get_session(self, session_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/sessions/{session_id}")

    def list_sessions(self, *, tenant_id: str | None = None, user_id: str | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if tenant_id:
            params["tenant_id"] = tenant_id
        if user_id:
            params["user_id"] = user_id
        return self._request("GET", "/v1/sessions", params=params)

    def list_messages(
        self, session_id: str, *, limit: int = 50, before_seq: int | None = None
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit}
        if before_seq is not None:
            params["before_seq"] = before_seq
        return self._request(
            "GET", f"/v1/sessions/{session_id}/messages", params=params
        )

    def delete_session(self, session_id: str) -> dict[str, Any]:
        return self._request("DELETE", f"/v1/sessions/{session_id}")

    # --- Runs ---
    def create_run(
        self,
        session_id: str,
        user_input: str,
        *,
        model: str | None = None,
        temperature: float | None = None,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        payload = {"session_id": session_id, "input": user_input}
        if model:
            payload["model"] = model
        if temperature is not None:
            payload["temperature"] = temperature
        if metadata:
            payload["metadata"] = metadata
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key else None
        return self._request("POST", "/v1/runs", json=payload, headers=headers)

    def create_async_run(
        self,
        session_id: str,
        user_input: str,
        *,
        model: str | None = None,
        temperature: float | None = None,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        payload = {"session_id": session_id, "input": user_input}
        if model:
            payload["model"] = model
        if temperature is not None:
            payload["temperature"] = temperature
        if metadata:
            payload["metadata"] = metadata
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key else None
        return self._request("POST", "/v1/runs/async", json=payload, headers=headers)

    def get_run(self, run_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/runs/{run_id}")

    def cancel_run(self, run_id: str) -> dict[str, Any]:
        return self._request("POST", f"/v1/runs/{run_id}/cancel")

    def resume_run(
        self,
        run_id: str,
        *,
        approved: bool,
        reviewer: str = "operator",
        comment: str = "",
        approval_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "approved": approved,
            "reviewer": reviewer,
            "comment": comment,
        }
        if approval_id:
            payload["approval_id"] = approval_id
        return self._request("POST", f"/v1/runs/{run_id}/resume", json=payload)

    def stream_run(
        self,
        session_id: str,
        user_input: str,
        *,
        model: str | None = None,
        idempotency_key: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        payload = {"session_id": session_id, "input": user_input}
        if model:
            payload["model"] = model
        headers = self._headers(
            {"Accept": "text/event-stream", **({"Idempotency-Key": idempotency_key} if idempotency_key else {})}
        )
        with self._client.stream(
            "POST", f"{self.base_url}/v1/runs/stream", json=payload, headers=headers
        ) as response:
            if response.status_code >= 400:
                response.read()
                raise HarnessAPIError(
                    response.status_code,
                    response.text or "stream request failed",
                )
            yield from _iter_sse(response.iter_lines())

    # --- Approvals ---
    def list_approvals(self, *, run_id: str | None = None) -> dict[str, Any]:
        params = {"run_id": run_id} if run_id else None
        return self._request("GET", "/v1/approvals", params=params)

    def preview_approval(self, approval_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/approvals/{approval_id}/preview")

    def decide_approval(
        self,
        approval_id: str,
        *,
        approved: bool,
        reviewer: str = "operator",
        comment: str = "",
        resume_async: bool = False,
    ) -> dict[str, Any]:
        payload = {"approved": approved, "reviewer": reviewer, "comment": comment}
        if resume_async:
            payload["resume_async"] = True
        return self._request(
            "POST",
            f"/v1/approvals/{approval_id}/decide",
            json=payload,
        )


def _iter_sse(lines: Iterator[str]) -> Iterator[dict[str, Any]]:
    event = "message"
    data_lines: list[str] = []
    for line in lines:
        if line == "":
            if data_lines:
                data_text = "\n".join(data_lines)
                try:
                    data = json.loads(data_text)
                except json.JSONDecodeError:
                    data = {"raw": data_text}
                yield {"event": event, "data": data}
            event = "message"
            data_lines = []
            continue
        if line.startswith("event:"):
            event = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].lstrip())
    if data_lines:
        try:
            data = json.loads("\n".join(data_lines))
        except json.JSONDecodeError:
            data = {"raw": "\n".join(data_lines)}
        yield {"event": event, "data": data}
