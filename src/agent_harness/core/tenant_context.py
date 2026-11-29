"""Request/run scoped tenant context used to set PostgreSQL RLS variables."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar, Token
from collections.abc import Iterator

_current_tenant: ContextVar[str | None] = ContextVar(
    "harness_current_tenant", default=None
)


def current_tenant() -> str | None:
    return _current_tenant.get()


def set_tenant(tenant_id: str | None) -> Token[str | None]:
    return _current_tenant.set(tenant_id)


def reset_tenant(token: Token[str | None]) -> None:
    _current_tenant.reset(token)


@contextmanager
def tenant_context(tenant_id: str | None) -> Iterator[None]:
    token = set_tenant(tenant_id)
    try:
        yield
    finally:
        reset_tenant(token)
