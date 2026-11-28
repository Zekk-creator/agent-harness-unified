"""JWT/OIDC verification for user-level identity."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import jwt
from jwt import InvalidTokenError, PyJWKClient

from agent_harness.config import JWTSettings


class JWTVerificationError(ValueError):
    """Raised when a bearer token cannot be verified or lacks required claims."""


class JWTVerifier:
    def __init__(self, settings: JWTSettings) -> None:
        self.settings = settings
        algorithm = settings.algorithm.upper()
        if not settings.enabled:
            raise ValueError("JWT is not enabled")
        if settings.jwks_url:
            self._jwks_client: PyJWKClient | None = PyJWKClient(settings.jwks_url)
            self._secret: str | None = None
        elif settings.secret:
            self._jwks_client = None
            self._secret = settings.secret
        else:
            raise ValueError("JWT enabled but neither HARNESS_JWT_SECRET nor HARNESS_JWT_JWKS_URL is configured")
        if algorithm.startswith("HS") and self._secret is None:
            raise ValueError("HS* JWT algorithms require HARNESS_JWT_SECRET")
        self.algorithm = algorithm

    def verify(self, token: str) -> dict[str, Any]:
        if self._jwks_client is not None:
            try:
                signing_key = self._jwks_client.get_signing_key_from_jwt(token).key
            except Exception as exc:
                raise JWTVerificationError(f"unable to resolve signing key: {exc}") from exc
        else:
            signing_key = self._secret
        options = {
            "require": ["exp"],
            "verify_aud": bool(self.settings.audience),
            "verify_iss": bool(self.settings.issuer),
            "leeway": timedelta(seconds=self.settings.leeway_seconds),
        }
        try:
            payload = jwt.decode(
                token,
                signing_key,
                algorithms=[self.algorithm],
                audience=self.settings.audience,
                issuer=self.settings.issuer,
                options=options,
            )
        except InvalidTokenError as exc:
            raise JWTVerificationError(str(exc)) from exc

        tenant = payload.get(self.settings.tenant_claim)
        user = payload.get(self.settings.user_claim)
        if not tenant or not user:
            raise JWTVerificationError(
                f"missing required claims '{self.settings.tenant_claim}'/'{self.settings.user_claim}'"
            )
        raw_roles = payload.get(self.settings.roles_claim, [])
        if isinstance(raw_roles, str):
            roles = tuple(part.strip() for part in raw_roles.split(",") if part.strip())
        elif isinstance(raw_roles, (list, tuple)):
            roles = tuple(str(part) for part in raw_roles if str(part).strip())
        else:
            roles = ()
        return {
            "tenant_id": str(tenant),
            "user_id": str(user),
            "roles": roles,
            "auth_type": "jwt",
            "legacy": False,
            "key_id": None,
        }
