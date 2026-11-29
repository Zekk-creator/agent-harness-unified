"""Vault keyring、KMS provider 与重加密测试。"""

from __future__ import annotations

import httpx
import unittest

from agent_harness.core.pii import HttpKMSKeyProvider, VaultCipher
from agent_harness.core.rotation import VaultKeyRotation
from agent_harness.core.types import Session
from agent_harness.storage.memory import InMemoryStorage

VAULT = {"forward_map": {"13812345678": "[PHONE_1]"}, "reverse_map": {}, "counters": {"PHONE": 1}}


class TestVaultKeyring(unittest.TestCase):
    def test_encrypt_with_key_id_and_decrypt_with_previous(self) -> None:
        old = VaultCipher("old-secret", key_id="v1")
        encrypted = old.encrypt(VAULT)
        self.assertEqual(encrypted["__key_id__"], "v1")
        self.assertNotIn("13812345678", str(encrypted))

        new = VaultCipher(
            "new-secret", key_id="v2", previous_keys={"v1": "old-secret"}
        )
        self.assertEqual(new.decrypt(encrypted), VAULT)
        new_encrypted = new.encrypt(VAULT)
        self.assertEqual(new_encrypted["__key_id__"], "v2")
        self.assertEqual(new.decrypt(new_encrypted), VAULT)

        only_new = VaultCipher("new-secret", key_id="v2")
        with self.assertRaises(ValueError):
            only_new.decrypt(encrypted)

    def test_legacy_ciphertext_without_key_id(self) -> None:
        old = VaultCipher("old-secret", key_id="v1")
        token = old.encrypt(VAULT)["__vault_enc__"]
        new = VaultCipher(
            "new-secret", key_id="v2", previous_keys={"v1": "old-secret"}
        )
        self.assertEqual(new.decrypt({"__vault_enc__": token}), VAULT)


class TestKMSProvider(unittest.TestCase):
    def test_kms_http_provider(self) -> None:
        calls = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            self.assertEqual(request.headers.get("authorization"), "Bearer token")
            return httpx.Response(200, json={"secret": "kms-secret"})

        client = httpx.Client(transport=httpx.MockTransport(handler))
        provider = HttpKMSKeyProvider("http://kms", "token", client=client)
        cipher = VaultCipher("", key_id="kms-v1", kms_provider=provider)
        encrypted = cipher.encrypt(VAULT)
        self.assertEqual(encrypted["__key_id__"], "kms-v1")
        self.assertEqual(cipher.decrypt(encrypted), VAULT)
        self.assertEqual(calls["n"], 1)


class TestVaultRotation(unittest.IsolatedAsyncioTestCase):
    async def test_rotate_same_key_id_with_new_secret(self) -> None:
        storage = InMemoryStorage()
        old = VaultCipher("old-secret", key_id="v1")
        new = VaultCipher("new-secret", key_id="v1")
        session = await storage.create_session(Session(title="same-id"))
        await storage.save_session_vault(session.session_id, old.encrypt(VAULT))

        result = await VaultKeyRotation(storage, old, new).run()
        self.assertEqual(result.rotated, 1)
        self.assertEqual(result.skipped, 0)
        stored = await storage.get_session(session.session_id)
        self.assertEqual(new.decrypt(stored.pii_vault), VAULT)

    async def test_rotate_old_and_plaintext_vaults(self) -> None:
        storage = InMemoryStorage()
        old = VaultCipher("old-secret", key_id="v1")
        new = VaultCipher(
            "new-secret", key_id="v2", previous_keys={"v1": "old-secret"}
        )
        old_session = await storage.create_session(Session(title="old"))
        await storage.save_session_vault(
            old_session.session_id, old.encrypt(VAULT)
        )
        plain_session = await storage.create_session(Session(title="plain"))
        await storage.save_session_vault(plain_session.session_id, dict(VAULT))

        dry = await VaultKeyRotation(storage, old, new).run(dry_run=True)
        self.assertEqual(dry.rotated, 2)
        stored = await storage.get_session(old_session.session_id)
        self.assertEqual(stored.pii_vault["__key_id__"], "v1")

        result = await VaultKeyRotation(storage, old, new).run()
        self.assertEqual(result.rotated, 2)
        self.assertEqual(result.failed, 0)

        only_new = VaultCipher("new-secret", key_id="v2")
        for session_id in (old_session.session_id, plain_session.session_id):
            session = await storage.get_session(session_id)
            self.assertEqual(session.pii_vault["__key_id__"], "v2")
            self.assertEqual(only_new.decrypt(session.pii_vault), VAULT)

        rerun = await VaultKeyRotation(storage, old, new).run()
        self.assertEqual(rerun.rotated, 0)
        self.assertEqual(rerun.skipped, 2)


if __name__ == "__main__":
    unittest.main()
