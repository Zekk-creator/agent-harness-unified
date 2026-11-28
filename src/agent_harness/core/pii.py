"""会话级 PII 双向映射（vault）与脱敏/还原器。

设计目标：
- 进入模型上下文前，把手机号/身份证/银行卡/邮箱替换成确定性占位符；
- 同一个会话内，同值永远映射到同一个占位符；
- 业务工具执行前按需还原，工具输出/模型输出再脱敏；
- vault 随会话落盘，进程重启或 HITL 恢复后仍能还原。
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any

from cryptography.fernet import Fernet, InvalidToken


PII_PLACEHOLDER_INSTRUCTION = (
    "【隐私占位符约定】对话中的 [PHONE_1]、[ID_CARD_1]、[BANK_CARD_1]、[EMAIL_1] 等"
    "是已脱敏的合法值。调用工具时必须原样传递这些占位符，不要要求用户提供真实值，"
    "也不要自行编造或替换；工具层会在执行前自动还原，最终回复也会按需还原。"
)


class VaultCipher:
    """会话 PII vault 的落盘加密（Fernet）。

    `secret_key` 为空时退化为明文，保持本地开发/旧数据兼容；
    生产应配置高熵随机值（例如 `openssl rand -hex 32`）。
    """

    ENCRYPTED_KEY = "__vault_enc__"

    def __init__(self, secret_key: str = "") -> None:
        self._fernet: Fernet | None = None
        if secret_key:
            digest = hashlib.sha256(secret_key.encode("utf-8")).digest()
            self._fernet = Fernet(base64.urlsafe_b64encode(digest))

    @property
    def enabled(self) -> bool:
        return self._fernet is not None

    def encrypt(self, vault: dict[str, Any]) -> dict[str, Any]:
        if self._fernet is None or not vault:
            return vault
        payload = json.dumps(vault, ensure_ascii=False).encode("utf-8")
        token = self._fernet.encrypt(payload).decode("ascii")
        return {self.ENCRYPTED_KEY: token}

    def decrypt(self, stored: dict[str, Any] | None) -> dict[str, Any]:
        if not stored:
            return {}
        token = stored.get(self.ENCRYPTED_KEY)
        if not token:
            # 兼容未加密的历史数据
            return dict(stored)
        if self._fernet is None:
            raise ValueError(
                "PII vault is encrypted but HARNESS_SECRET_KEY is not configured"
            )
        try:
            decrypted = self._fernet.decrypt(str(token).encode("ascii"))
        except InvalidToken as exc:
            raise ValueError(
                "failed to decrypt PII vault; check HARNESS_SECRET_KEY"
            ) from exc
        data = json.loads(decrypted.decode("utf-8"))
        return data if isinstance(data, dict) else {}


@dataclass
class PIIVault:
    forward_map: dict[str, str] = field(default_factory=dict)
    reverse_map: dict[str, str] = field(default_factory=dict)
    counters: dict[str, int] = field(default_factory=dict)

    def get_or_create_token(self, category: str, raw_value: str) -> str:
        existing = self.forward_map.get(raw_value)
        if existing is not None:
            return existing

        next_idx = self.counters.get(category, 0) + 1
        self.counters[category] = next_idx
        placeholder = f"[{category}_{next_idx}]"
        self.forward_map[raw_value] = placeholder
        self.reverse_map[placeholder] = raw_value
        return placeholder

    def to_dict(self) -> dict[str, Any]:
        return {
            "forward_map": dict(self.forward_map),
            "reverse_map": dict(self.reverse_map),
            "counters": dict(self.counters),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "PIIVault":
        if not data:
            return cls()
        return cls(
            forward_map=dict(data.get("forward_map") or {}),
            reverse_map=dict(data.get("reverse_map") or {}),
            counters=dict(data.get("counters") or {}),
        )


class PIISanitizer:
    """PII 双向脱敏与还原网关。"""

    # 顺序很重要：长数字模式（身份证、银行卡）必须排在 11 位手机号之前。
    DEFAULT_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
        (
            "ID_CARD",
            re.compile(
                r"(?<!\d)[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])"
                r"(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx](?!\d)"
            ),
        ),
        ("BANK_CARD", re.compile(r"(?<!\d)\d{16,19}(?!\d)")),
        ("EMAIL", re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")),
        ("PHONE", re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")),
    )

    def __init__(
        self,
        rules: tuple[tuple[str, re.Pattern[str]], ...] | None = None,
    ) -> None:
        self.rules = rules or self.DEFAULT_RULES

    def sanitize_text(self, text: str, vault: PIIVault) -> str:
        if not text:
            return text
        masked = text
        for category, pattern in self.rules:
            def _replacer(match: re.Match[str], cat: str = category) -> str:
                return vault.get_or_create_token(cat, match.group(0))

            masked = pattern.sub(_replacer, masked)
        return masked

    def restore_text(self, text: str, vault: PIIVault) -> str:
        if not text or not vault.reverse_map:
            return text
        restored = text
        for placeholder, raw_value in vault.reverse_map.items():
            if placeholder in restored:
                restored = restored.replace(placeholder, raw_value)
        return restored

    def restore_payload(self, payload: Any, vault: PIIVault) -> Any:
        if isinstance(payload, str):
            return self.restore_text(payload, vault)
        if isinstance(payload, dict):
            return {key: self.restore_payload(value, vault) for key, value in payload.items()}
        if isinstance(payload, list):
            return [self.restore_payload(item, vault) for item in payload]
        return payload

    def sanitize_payload(self, payload: Any, vault: PIIVault) -> Any:
        if isinstance(payload, str):
            return self.sanitize_text(payload, vault)
        if isinstance(payload, dict):
            return {key: self.sanitize_payload(value, vault) for key, value in payload.items()}
        if isinstance(payload, list):
            return [self.sanitize_payload(item, vault) for item in payload]
        return payload
