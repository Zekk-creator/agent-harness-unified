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

from agent_harness.core.kms import EnvelopeKeyProvider

from cryptography.fernet import Fernet, InvalidToken


PII_PLACEHOLDER_INSTRUCTION = (
    "【隐私占位符约定】对话中的 [PHONE_1]、[ID_CARD_1]、[BANK_CARD_1]、[EMAIL_1] 等"
    "是已脱敏的合法值。调用工具时必须原样传递这些占位符，不要要求用户提供真实值，"
    "也不要自行编造或替换；工具层会在执行前自动还原，最终回复也会按需还原。"
)


class HttpKMSKeyProvider:
    """通用 KMS/密钥服务适配器：GET {base_url}/keys/{key_id} -> {"secret": "..."}."""

    def __init__(
        self,
        base_url: str,
        token: str = "",
        timeout_seconds: float = 5.0,
        client: Any | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout_seconds = timeout_seconds
        self._client = client
        self._cache: dict[str, str] = {}

    def get_secret(self, key_id: str) -> str | None:
        if key_id in self._cache:
            return self._cache[key_id]
        import httpx

        headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
        if self._client is not None:
            response = self._client.get(
                f"{self.base_url}/keys/{key_id}", headers=headers
            )
            response.raise_for_status()
            data = response.json()
        else:
            with httpx.Client(timeout=self.timeout_seconds) as client:
                response = client.get(
                    f"{self.base_url}/keys/{key_id}", headers=headers
                )
                response.raise_for_status()
                data = response.json()
        secret = data.get("secret") or data.get("key") if isinstance(data, dict) else None
        if not secret:
            raise ValueError(f"KMS did not return key material for '{key_id}'")
        self._cache[key_id] = str(secret)
        return str(secret)


def _fernet_from_secret(secret: str) -> Fernet:
    digest = hashlib.sha256(secret.encode("utf-8")).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def _fernet_from_bytes(data_key: bytes) -> Fernet:
    digest = hashlib.sha256(data_key).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


class VaultCipher:
    """会话 PII vault 的落盘加密（Fernet），支持 keyring 与轮换。

    - 写入使用 active key，并记录 `__key_id__`；
    - 读取按 key_id 选 key，缺失时尝试 active/previous（兼容旧密文）；
    - `secret_key` 为空且无 KMS 时退化为明文。
    """

    ENCRYPTED_KEY = "__vault_enc__"
    KEY_ID = "__key_id__"
    WRAPPED_KEY = "__kms_wrapped_key__"
    KMS_PROVIDER = "__kms_provider__"

    def __init__(
        self,
        secret_key: str = "",
        *,
        key_id: str = "v1",
        previous_keys: dict[str, str] | None = None,
        kms_provider: HttpKMSKeyProvider | None = None,
        envelope_provider: EnvelopeKeyProvider | None = None,
    ) -> None:
        self.key_id = key_id or "v1"
        self._kms_provider = kms_provider
        self._envelope_provider = envelope_provider
        self._fernets: dict[str, Fernet] = {}
        self._active_secret_present = (
            bool(secret_key) or kms_provider is not None or envelope_provider is not None
        )
        if secret_key:
            self._fernets[self.key_id] = _fernet_from_secret(secret_key)
        for old_key_id, old_secret in (previous_keys or {}).items():
            if not old_secret or str(old_key_id) == self.key_id:
                continue
            self._fernets[str(old_key_id)] = _fernet_from_secret(str(old_secret))

    @property
    def enabled(self) -> bool:
        return self._active_secret_present

    def _fernet_for(self, key_id: str) -> Fernet | None:
        if key_id in self._fernets:
            return self._fernets[key_id]
        if self._kms_provider is not None:
            secret = self._kms_provider.get_secret(key_id)
            if secret:
                self._fernets[key_id] = _fernet_from_secret(secret)
                return self._fernets[key_id]
        return None

    def encrypt(self, vault: dict[str, Any]) -> dict[str, Any]:
        if not self.enabled or not vault:
            return vault
        if self._envelope_provider is not None:
            data_key, wrapped_key = self._envelope_provider.generate_data_key(
                self.key_id
            )
            fernet = _fernet_from_bytes(data_key)
            payload = json.dumps(vault, ensure_ascii=False).encode("utf-8")
            token = fernet.encrypt(payload).decode("ascii")
            return {
                self.ENCRYPTED_KEY: token,
                self.KEY_ID: self.key_id,
                self.WRAPPED_KEY: base64.b64encode(wrapped_key).decode("ascii"),
                self.KMS_PROVIDER: self._envelope_provider.name,
            }
        fernet = self._fernet_for(self.key_id)
        if fernet is None:
            raise ValueError(
                f"no encryption key available for active key id '{self.key_id}'"
            )
        payload = json.dumps(vault, ensure_ascii=False).encode("utf-8")
        token = fernet.encrypt(payload).decode("ascii")
        return {self.ENCRYPTED_KEY: token, self.KEY_ID: self.key_id}

    def decrypt(self, stored: dict[str, Any] | None) -> dict[str, Any]:
        if not stored:
            return {}
        token = stored.get(self.ENCRYPTED_KEY)
        if not token:
            # 兼容未加密的历史数据
            return dict(stored)

        if stored.get(self.WRAPPED_KEY):
            if self._envelope_provider is None:
                raise ValueError(
                    "PII vault was encrypted by a native KMS adapter, but no "
                    "envelope provider is configured"
                )
            try:
                wrapped_key = base64.b64decode(str(stored[self.WRAPPED_KEY]))
                data_key = self._envelope_provider.decrypt_data_key(
                    wrapped_key, str(stored.get(self.KEY_ID) or self.key_id)
                )
                decrypted = _fernet_from_bytes(data_key).decrypt(
                    str(token).encode("ascii")
                )
                data = json.loads(decrypted.decode("utf-8"))
                return data if isinstance(data, dict) else {}
            except Exception as exc:
                raise ValueError(
                    f"failed to decrypt PII vault with native KMS: {exc}"
                ) from exc

        key_id = stored.get(self.KEY_ID)
        candidates: list[str]
        if key_id:
            candidates = [str(key_id)]
        else:
            candidates = [self.key_id, *self._fernets.keys()]
        seen: set[str] = set()
        for candidate in candidates:
            if candidate in seen:
                continue
            seen.add(candidate)
            fernet = self._fernet_for(candidate)
            if fernet is None:
                continue
            try:
                decrypted = fernet.decrypt(str(token).encode("ascii"))
            except InvalidToken:
                continue
            data = json.loads(decrypted.decode("utf-8"))
            return data if isinstance(data, dict) else {}
        raise ValueError(
            f"failed to decrypt PII vault (key_id={key_id or 'legacy'}); "
            "check active/previous secret keys or KMS"
        )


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
