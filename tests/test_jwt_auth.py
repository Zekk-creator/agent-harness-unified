"""用户级 JWT 身份、租户/用户隔离与管理员绕过测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import unittest

import jwt
from fastapi.testclient import TestClient

from agent_harness.config import HarnessSettings, JWTSettings
from agent_harness.core.auth import JWTVerificationError, JWTVerifier
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage

SECRET = "unit-test-jwt-secret"
ISSUER = "harness-test"
AUDIENCE = "harness-api"


def make_token(
    user: str,
    tenant: str = "acme",
    roles: tuple[str, ...] = ("user",),
    *,
    secret: str = SECRET,
    issuer: str = ISSUER,
    audience: str = AUDIENCE,
    expires_in: int = 300,
) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": user,
            "tenant_id": tenant,
            "roles": list(roles),
            "iss": issuer,
            "aud": audience,
            "iat": now,
            "exp": now + timedelta(seconds=expires_in),
        },
        secret,
        algorithm="HS256",
    )


class TestJWTVerifier(unittest.TestCase):
    def test_verify_and_invalid_config(self) -> None:
        verifier = JWTVerifier(
            JWTSettings(
                enabled=True,
                secret=SECRET,
                issuer=ISSUER,
                audience=AUDIENCE,
            )
        )
        principal = verifier.verify(make_token("u1", roles=("ops",)))
        self.assertEqual(principal["user_id"], "u1")
        self.assertEqual(principal["tenant_id"], "acme")
        self.assertEqual(principal["roles"], ("ops",))

        with self.assertRaises(JWTVerificationError):
            verifier.verify(make_token("u1", secret="wrong"))
        with self.assertRaises(ValueError):
            JWTVerifier(JWTSettings(enabled=True))


class TestJWTHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        settings = HarnessSettings(
            storage_backend="memory",
            provider="mock",
            auth_required=True,
            jwt=JWTSettings(
                enabled=True,
                secret=SECRET,
                algorithm="HS256",
                issuer=ISSUER,
                audience=AUDIENCE,
                admin_role="admin",
            ),
        )
        self.container = build_container(
            settings=settings, storage=self.storage, provider=self.provider
        )
        self.client = TestClient(create_app(self.container))

    def _headers(self, user: str, roles: tuple[str, ...] = ("user",)) -> dict[str, str]:
        return {"Authorization": f"Bearer {make_token(user, roles=roles)}"}

    def test_missing_invalid_and_expired_tokens(self) -> None:
        self.assertEqual(self.client.get("/v1/sessions").status_code, 401)
        self.assertEqual(
            self.client.get(
                "/v1/sessions", headers={"Authorization": "Bearer not-a-jwt"}
            ).status_code,
            401,
        )
        expired = make_token("u1", expires_in=-10)
        self.assertEqual(
            self.client.get(
                "/v1/sessions", headers={"Authorization": f"Bearer {expired}"}
            ).status_code,
            401,
        )
        wrong_issuer = make_token("u1", issuer="other")
        self.assertEqual(
            self.client.get(
                "/v1/sessions", headers={"Authorization": f"Bearer {wrong_issuer}"}
            ).status_code,
            401,
        )

    def test_claims_define_identity_and_ignore_spoofed_body(self) -> None:
        headers = self._headers("u1", ("ops",))
        created = self.client.post(
            "/v1/sessions",
            headers=headers,
            json={
                "tenant_id": "spoofed-tenant",
                "user_id": "spoofed-user",
                "user_roles": ["admin"],
                "title": "jwt session",
            },
        )
        self.assertEqual(created.status_code, 201)
        session = created.json()
        self.assertEqual(session["tenant_id"], "acme")
        self.assertEqual(session["user_id"], "u1")
        self.assertEqual(session["user_roles"], ["ops"])

        me = self.client.get("/v1/auth/me", headers=headers).json()
        self.assertEqual(me["tenant_id"], "acme")
        self.assertEqual(me["user_id"], "u1")
        self.assertEqual(me["roles"], ["ops"])
        self.assertEqual(me["auth_type"], "jwt")

        # 租户头不能覆盖 token 的 tenant
        mismatch = self.client.post(
            "/v1/sessions",
            headers={**headers, "X-Tenant-Id": "other"},
            json={"title": "mismatch"},
        )
        self.assertEqual(mismatch.status_code, 403)

    def test_user_isolation_and_admin_bypass(self) -> None:
        session = self.client.post(
            "/v1/sessions",
            headers=self._headers("u1"),
            json={"title": "u1-session"},
        ).json()
        session_id = session["session_id"]

        self.assertEqual(
            self.client.get(f"/v1/sessions/{session_id}", headers=self._headers("u2")).status_code,
            404,
        )
        self.assertEqual(
            self.client.get(
                f"/v1/sessions/{session_id}", headers=self._headers("admin", ("admin",))
            ).status_code,
            200,
        )

        # 普通用户列表只看到自己的会话
        u2_sessions = self.client.get("/v1/sessions", headers=self._headers("u2")).json()
        self.assertEqual(u2_sessions["sessions"], [])
        admin_sessions = self.client.get(
            "/v1/sessions", headers=self._headers("admin", ("admin",))
        ).json()
        self.assertEqual(len(admin_sessions["sessions"]), 1)


if __name__ == "__main__":
    unittest.main()
