"""Re-encrypt PII vaults from an old key to a new active key."""

from __future__ import annotations

from dataclasses import dataclass, field

from agent_harness.core.pii import VaultCipher
from agent_harness.storage.base import StorageBackend


@dataclass
class RotationResult:
    scanned: int = 0
    rotated: int = 0
    skipped: int = 0
    conflicts: int = 0
    failed: int = 0
    dry_run: bool = False
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "scanned": self.scanned,
            "rotated": self.rotated,
            "skipped": self.skipped,
            "conflicts": self.conflicts,
            "failed": self.failed,
            "dry_run": self.dry_run,
            "errors": self.errors,
        }


class VaultKeyRotation:
    def __init__(
        self,
        storage: StorageBackend,
        old_cipher: VaultCipher,
        new_cipher: VaultCipher,
    ) -> None:
        self.storage = storage
        self.old_cipher = old_cipher
        self.new_cipher = new_cipher

    async def run(
        self, *, batch_size: int = 100, dry_run: bool = False
    ) -> RotationResult:
        result = RotationResult(dry_run=dry_run)
        after_session_id: str | None = None
        while True:
            sessions = await self.storage.list_sessions_with_vault(
                batch_size, after_session_id
            )
            if not sessions:
                break
            for session in sessions:
                result.scanned += 1
                stored = session.pii_vault
                if not stored:
                    result.skipped += 1
                    continue
                if stored.get(VaultCipher.KEY_ID) == self.new_cipher.key_id:
                    # Key id can be intentionally reused when rotating secret
                    # material; only skip if the new cipher can actually read it.
                    try:
                        self.new_cipher.decrypt(stored)
                    except ValueError:
                        pass
                    else:
                        result.skipped += 1
                        continue
                try:
                    plaintext = self.old_cipher.decrypt(stored)
                except ValueError:
                    try:
                        self.new_cipher.decrypt(stored)
                    except ValueError:
                        result.failed += 1
                        result.errors.append(f"{session.session_id}: cannot decrypt")
                        continue
                    result.skipped += 1
                    continue
                try:
                    encrypted = self.new_cipher.encrypt(plaintext)
                except Exception as exc:
                    result.failed += 1
                    result.errors.append(
                        f"{session.session_id}: encrypt failed: {exc}"
                    )
                    continue
                if dry_run:
                    result.rotated += 1
                    continue
                updated = await self.storage.update_session_vault_if(
                    session.session_id, stored, encrypted
                )
                if updated:
                    result.rotated += 1
                else:
                    result.conflicts += 1
            after_session_id = sessions[-1].session_id
        return result
