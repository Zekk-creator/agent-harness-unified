"""KMS 原生 envelope adapter 测试（不依赖真实云凭证）。"""

from __future__ import annotations

import unittest

from agent_harness.core.kms import AwsKMSEnvelopeProvider
from agent_harness.core.pii import VaultCipher


class FakeEnvelopeProvider:
    name = "fake-kms"

    def __init__(self) -> None:
        self._keys: dict[bytes, bytes] = {}

    def generate_data_key(self, key_id: str) -> tuple[bytes, bytes]:
        data_key = b"data-key-" + key_id.encode()
        wrapped = b"wrapped-" + key_id.encode()
        self._keys[wrapped] = data_key
        return data_key, wrapped

    def decrypt_data_key(self, wrapped_key: bytes, key_id: str | None = None) -> bytes:
        return self._keys[wrapped_key]


class FakeKMSClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    def generate_data_key(self, **kwargs):
        self.calls.append(("generate", kwargs))
        return {"Plaintext": b"plain-data-key", "CiphertextBlob": b"wrapped-data-key"}

    def decrypt(self, **kwargs):
        self.calls.append(("decrypt", kwargs))
        return {"Plaintext": b"plain-data-key"}


class TestNativeKMS(unittest.TestCase):
    def test_envelope_cipher_roundtrip_and_rotation(self) -> None:
        provider = FakeEnvelopeProvider()
        cipher = VaultCipher(envelope_provider=provider, key_id="v1")
        stored = cipher.encrypt({"forward_map": {"+8613800000000": "[PHONE_1]"}})
        self.assertIn(VaultCipher.WRAPPED_KEY, stored)
        self.assertEqual(stored[VaultCipher.KMS_PROVIDER], "fake-kms")
        self.assertEqual(cipher.decrypt(stored)["forward_map"]["+8613800000000"], "[PHONE_1]")

        rotated = VaultCipher(envelope_provider=provider, key_id="v2")
        self.assertEqual(rotated.decrypt(stored)["forward_map"]["+8613800000000"], "[PHONE_1]")
        fresh = rotated.encrypt({"x": "y"})
        self.assertEqual(fresh[VaultCipher.KEY_ID], "v2")

    def test_envelope_without_provider_fails_closed(self) -> None:
        provider = FakeEnvelopeProvider()
        stored = VaultCipher(envelope_provider=provider).encrypt({"x": "y"})
        with self.assertRaises(ValueError):
            VaultCipher().decrypt(stored)

    def test_aws_provider_uses_generate_data_key_and_decrypt(self) -> None:
        client = FakeKMSClient()
        provider = AwsKMSEnvelopeProvider("alias/harness", client=client)
        plaintext, wrapped = provider.generate_data_key("alias/harness")
        self.assertEqual(plaintext, b"plain-data-key")
        self.assertEqual(wrapped, b"wrapped-data-key")
        self.assertEqual(provider.decrypt_data_key(wrapped), b"plain-data-key")
        self.assertEqual(client.calls[0][1]["KeySpec"], "AES_256")
        self.assertEqual(client.calls[1][1]["CiphertextBlob"], b"wrapped-data-key")

    def test_aws_cipher_roundtrip(self) -> None:
        client = FakeKMSClient()
        provider = AwsKMSEnvelopeProvider("alias/harness", client=client)
        cipher = VaultCipher(envelope_provider=provider)
        stored = cipher.encrypt({"phone": "+8613900000000"})
        self.assertEqual(cipher.decrypt(stored), {"phone": "+8613900000000"})
        # Vault key ids like "v1" must never be sent as the AWS KMS KeyId.
        self.assertEqual(client.calls[0][1]["KeyId"], "alias/harness")


if __name__ == "__main__":
    unittest.main()
