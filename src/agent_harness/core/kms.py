"""Native KMS envelope-encryption adapters.

The HTTP provider in ``pii`` returns a stable secret per key id. Cloud KMS
services deliberately do not expose stable key material, so native adapters
use envelope encryption instead: KMS generates a per-write data key, the
plaintext data key encrypts the vault, and only the KMS-wrapped data key is
stored next to the ciphertext.
"""

from __future__ import annotations

from typing import Any, Protocol


class EnvelopeKeyProvider(Protocol):
    name: str

    def generate_data_key(self, key_id: str) -> tuple[bytes, bytes]:
        """Return (plaintext_data_key, kms_wrapped_data_key)."""

    def decrypt_data_key(
        self, wrapped_key: bytes, key_id: str | None = None
    ) -> bytes:
        """Unwrap a KMS data key and return the plaintext bytes."""


class AwsKMSEnvelopeProvider:
    """AWS KMS envelope provider using ``GenerateDataKey``/``Decrypt``.

    Install boto3 separately (``pip install boto3``) or pass an existing
    boto3 KMS client for tests/DI.
    """

    name = "aws-kms"

    def __init__(
        self,
        key_id: str,
        *,
        region_name: str | None = None,
        client: Any | None = None,
    ) -> None:
        if not key_id:
            raise ValueError("AWS KMS key_id is required")
        self.key_id = key_id
        if client is not None:
            self._client = client
        else:
            try:
                import boto3  # type: ignore[import-not-found]
            except ImportError as exc:
                raise RuntimeError(
                    "boto3 is required for the AWS KMS adapter; install with: pip install boto3"
                ) from exc
            self._client = boto3.client("kms", region_name=region_name)

    def generate_data_key(self, key_id: str) -> tuple[bytes, bytes]:
        # For a native KMS the resolved key is the configured AWS key, not the
        # harness vault key id (e.g. "v1"). Passing the latter to AWS fails.
        response = self._client.generate_data_key(
            KeyId=self.key_id, KeySpec="AES_256"
        )
        return bytes(response["Plaintext"]), bytes(response["CiphertextBlob"])

    def decrypt_data_key(
        self, wrapped_key: bytes, key_id: str | None = None
    ) -> bytes:
        response = self._client.decrypt(CiphertextBlob=wrapped_key)
        return bytes(response["Plaintext"])
