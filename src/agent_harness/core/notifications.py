"""Best-effort outbound webhook notifications (approval lifecycle)."""

from __future__ import annotations

import logging
from typing import Any

import httpx

from agent_harness.core.types import utc_now

logger = logging.getLogger(__name__)


class WebhookNotifier:
    def __init__(
        self,
        url: str,
        token: str = "",
        timeout_seconds: float = 5.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.url = url
        self.token = token
        self.timeout_seconds = timeout_seconds
        self._client = client

    @property
    def enabled(self) -> bool:
        return bool(self.url)

    async def notify(self, event: str, payload: dict[str, Any]) -> bool:
        if not self.enabled:
            return False
        body = {
            "event": event,
            "timestamp": utc_now().isoformat(),
            "payload": payload,
        }
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        try:
            if self._client is not None:
                response = await self._client.post(
                    self.url, json=body, headers=headers
                )
            else:
                async with httpx.AsyncClient(timeout=self.timeout_seconds) as client:
                    response = await client.post(
                        self.url, json=body, headers=headers
                    )
            if response.status_code >= 300:
                logger.warning(
                    "webhook notification failed status=%s event=%s",
                    response.status_code,
                    event,
                )
                return False
            return True
        except Exception:
            logger.warning("webhook notification error event=%s", event, exc_info=True)
            return False
