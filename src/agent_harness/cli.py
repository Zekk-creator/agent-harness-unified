"""Command-line interface for operating Agent Harness."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import click
import uvicorn
from rich.console import Console
from rich.table import Table

from agent_harness.config import configure_logging, load_settings
from agent_harness.core.api_keys import generate_api_key, hash_api_key
from agent_harness.core.errors import HarnessError
from agent_harness.core.pii import VaultCipher
from agent_harness.core.rotation import VaultKeyRotation
from agent_harness.core.spec import TenantAgentPolicy, resolve_agent_spec
from agent_harness.core.tenant_context import tenant_context
from agent_harness.rls import setup_rls_role
from agent_harness.core.types import (
    ApiKey,
    Session,
    TenantAgentGrant,
    TenantQuota,
    utc_now,
)
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.postgres import PostgresStorage

console = Console()


@click.group()
def cli() -> None:
    """Agent Harness Runtime CLI."""


@cli.command()
@click.option("--host", default=None, help="Bind host (defaults to HARNESS_HOST).")
@click.option("--port", default=None, type=int, help="Bind port (defaults to HARNESS_PORT).")
@click.option("--reload", is_flag=True, default=False, help="Enable auto-reload for development.")
def serve(host: str | None, port: int | None, reload: bool) -> None:
    """Start the Agent Harness FastAPI HTTP/SSE server."""
    settings = load_settings()
    configure_logging(settings.log_level)
    bind_host = host or settings.host
    bind_port = port or settings.port
    console.print(
        f"[bold green]Starting Agent Harness[/] on http://{bind_host}:{bind_port} "
        f"(storage={settings.storage_backend}, provider={settings.provider})"
    )
    if reload:
        uvicorn.run(
            "agent_harness.server.app:create_app",
            factory=True,
            host=bind_host,
            port=bind_port,
            reload=True,
        )
    else:
        uvicorn.run(create_app(), host=bind_host, port=bind_port)


@cli.command()
@click.option(
    "--migrations-dir",
    default="migrations",
    show_default=True,
    help="Directory containing SQL migration files.",
)
def migrate(migrations_dir: str) -> None:
    """Apply PostgreSQL schema migrations."""
    settings = load_settings()

    async def _run() -> list[str]:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn,
            min_pool_size=1,
            max_pool_size=2,
        )
        await storage.initialize()
        try:
            return await storage.apply_migrations(Path(migrations_dir))
        finally:
            await storage.close()

    applied = asyncio.run(_run())
    console.print(f"[bold green]Applied migrations:[/] {', '.join(applied) or 'none'}")


@cli.command("create-api-key")
@click.option("--tenant", required=True, help="Tenant id this key belongs to.")
@click.option("--name", default="default", show_default=True, help="Human-readable key name.")
@click.option("--roles", default="user", show_default=True, help="Comma-separated roles.")
def create_api_key_command(tenant: str, name: str, roles: str) -> None:
    """Create a per-tenant API key. The plaintext key is shown only once."""
    settings = load_settings()
    raw_key = generate_api_key(tenant)
    roles_tuple = tuple(part.strip() for part in roles.split(",") if part.strip())
    api_key = ApiKey(
        tenant_id=tenant,
        name=name,
        key_hash=hash_api_key(raw_key),
        roles=roles_tuple or ("user",),
    )

    async def _run() -> None:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            await storage.create_api_key(api_key)
        finally:
            await storage.close()

    asyncio.run(_run())
    console.print(f"[bold green]Created API key[/] key_id={api_key.key_id} tenant={tenant}")
    console.print("[bold yellow]Plaintext (shown only once):[/]")
    console.print(raw_key)


@cli.command("list-api-keys")
@click.option("--tenant", default=None, help="Filter by tenant id.")
def list_api_keys_command(tenant: str | None) -> None:
    """List per-tenant API keys (hashes are never printed)."""
    settings = load_settings()

    async def _run() -> list[ApiKey]:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            return await storage.list_api_keys(tenant)
        finally:
            await storage.close()

    keys = asyncio.run(_run())
    table = Table(title="API Keys")
    for column in ("Key ID", "Tenant", "Name", "Roles", "Active", "Created", "Last Used"):
        table.add_column(column)
    for key in keys:
        table.add_row(
            key.key_id,
            key.tenant_id,
            key.name,
            ",".join(key.roles),
            str(key.active),
            key.created_at.isoformat(),
            key.last_used_at.isoformat() if key.last_used_at else "-",
        )
    console.print(table)


@cli.command("revoke-api-key")
@click.argument("key_id")
def revoke_api_key_command(key_id: str) -> None:
    """Revoke a per-tenant API key by key id."""
    settings = load_settings()

    async def _run() -> None:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            await storage.revoke_api_key(key_id)
        finally:
            await storage.close()

    asyncio.run(_run())
    console.print(f"[bold green]Revoked API key:[/] {key_id}")


@cli.command("set-quota")
@click.option("--tenant", required=True, help="Tenant id.")
@click.option("--max-concurrent-runs", default=0, type=int, show_default=True, help="0 = unlimited.")
@click.option("--max-requests-per-minute", default=0, type=int, show_default=True, help="0 = unlimited.")
@click.option("--max-tokens-per-day", default=0, type=int, show_default=True, help="0 = unlimited.")
def set_quota_command(
    tenant: str,
    max_concurrent_runs: int,
    max_requests_per_minute: int,
    max_tokens_per_day: int,
) -> None:
    """Create or update a tenant quota."""
    settings = load_settings()
    quota = TenantQuota(
        tenant_id=tenant,
        max_concurrent_runs=max_concurrent_runs,
        max_requests_per_minute=max_requests_per_minute,
        max_tokens_per_day=max_tokens_per_day,
    )

    async def _run() -> TenantQuota:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            return await storage.set_tenant_quota(quota)
        finally:
            await storage.close()

    saved = asyncio.run(_run())
    console.print(
        f"[bold green]Quota saved[/] tenant={saved.tenant_id} "
        f"concurrency={saved.max_concurrent_runs} "
        f"rpm={saved.max_requests_per_minute} "
        f"tokens/day={saved.max_tokens_per_day}"
    )


@cli.command("show-quota")
@click.option("--tenant", default=None, help="Filter by tenant id.")
def show_quota_command(tenant: str | None) -> None:
    """Show tenant quotas and today's usage."""
    settings = load_settings()

    async def _run() -> tuple[list[TenantQuota], dict[str, object]]:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            if tenant:
                quota = await storage.get_tenant_quota(tenant)
                quotas = [quota] if quota else []
                usage = await storage.get_tenant_usage(tenant, utc_now().date())
                return quotas, {tenant: usage}
            quotas = await storage.list_tenant_quotas()
            usage_map = {}
            for item in quotas:
                usage_map[item.tenant_id] = await storage.get_tenant_usage(
                    item.tenant_id, utc_now().date()
                )
            return quotas, usage_map
        finally:
            await storage.close()

    quotas, usage_map = asyncio.run(_run())
    table = Table(title="Tenant Quotas")
    for column in (
        "Tenant",
        "Concurrent",
        "RPM",
        "Tokens/Day",
        "Used Today",
        "Runs Today",
    ):
        table.add_column(column)
    for quota in quotas:
        usage = usage_map.get(quota.tenant_id)
        table.add_row(
            quota.tenant_id,
            str(quota.max_concurrent_runs),
            str(quota.max_requests_per_minute),
            str(quota.max_tokens_per_day),
            str(getattr(usage, "tokens_used", 0)),
            str(getattr(usage, "runs_count", 0)),
        )
    console.print(table)


@cli.command("set-agent-policy")
@click.option("--tenant", required=True, help="Tenant id.")
@click.option("--agent", "agent_id", required=True, help="AgentSpec id to grant.")
@click.option(
    "--version",
    "versions",
    multiple=True,
    help="Allowed version (repeatable). Omit to allow all versions.",
)
@click.option("--disable", is_flag=True, default=False, help="Keep the row but deny access.")
def set_agent_policy_command(
    tenant: str, agent_id: str, versions: tuple[str, ...], disable: bool
) -> None:
    """Grant a tenant access to an AgentSpec (creates an allowlist on first use)."""
    if any(not version.strip() for version in versions):
        raise click.BadParameter("versions must be non-empty strings")
    settings = load_settings()
    grant = TenantAgentGrant(
        tenant_id=tenant,
        agent_id=agent_id,
        versions=tuple(version.strip() for version in versions),
        enabled=not disable,
    )

    async def _run() -> TenantAgentGrant:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            return await storage.upsert_tenant_agent_grant(grant)
        finally:
            await storage.close()

    saved = asyncio.run(_run())
    scope = ", ".join(saved.versions) if saved.versions else "all versions"
    console.print(
        f"[green]Agent policy saved[/] tenant={saved.tenant_id} agent={saved.agent_id} "
        f"versions={scope} enabled={saved.enabled}"
    )


@cli.command("show-agent-policy")
@click.option("--tenant", required=True, help="Tenant id.")
def show_agent_policy_command(tenant: str) -> None:
    """Show a tenant's AgentSpec allowlist."""
    settings = load_settings()

    async def _run() -> list[TenantAgentGrant]:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            return await storage.list_tenant_agent_grants(tenant)
        finally:
            await storage.close()

    grants = asyncio.run(_run())
    if not grants:
        console.print(
            f"[yellow]No Agent allowlist for tenant {tenant}; all agents are allowed.[/]"
        )
        return
    table = Table(title=f"Agent Allowlist · {tenant}")
    for column in ("Agent", "Versions", "Enabled", "Updated"):
        table.add_column(column)
    for grant in grants:
        table.add_row(
            grant.agent_id,
            ", ".join(grant.versions) if grant.versions else "all",
            str(grant.enabled),
            grant.updated_at.isoformat(),
        )
    console.print(table)


@cli.command("clear-agent-policy")
@click.option("--tenant", required=True, help="Tenant id.")
@click.option("--agent", "agent_id", default=None, help="Only clear one agent.")
def clear_agent_policy_command(tenant: str, agent_id: str | None) -> None:
    """Remove allowlist rows; removing the last row restores legacy allow-all."""
    settings = load_settings()

    async def _run() -> int:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            return await storage.delete_tenant_agent_grants(tenant, agent_id)
        finally:
            await storage.close()

    removed = asyncio.run(_run())
    target = f"agent={agent_id}" if agent_id else "all agents"
    console.print(f"[green]Removed {removed} policy row(s)[/] tenant={tenant} {target}")


@cli.command("purge")
@click.option("--older-than-days", required=True, type=int, help="Delete sessions older than N days.")
@click.option("--tenant", default=None, help="Optional tenant filter.")
@click.option("--dry-run", is_flag=True, default=False, help="Only count candidates.")
def purge_command(older_than_days: int, tenant: str | None, dry_run: bool) -> None:
    """Delete expired sessions and maintenance records."""
    settings = load_settings()
    cutoff = utc_now() - timedelta(days=max(0, older_than_days))

    async def _run() -> tuple[int, int, int]:
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            sessions = await storage.count_sessions_before(cutoff, tenant)
            if dry_run:
                return sessions, 0, 0
            sessions = await storage.purge_sessions_before(cutoff, tenant)
            idempotency = await storage.purge_idempotency_before(cutoff, tenant)
            windows = await storage.purge_rate_limit_windows_before(cutoff, tenant)
            return sessions, idempotency, windows
        finally:
            await storage.close()

    sessions, idempotency, windows = asyncio.run(_run())
    if dry_run:
        console.print(f"[bold yellow]Dry run:[/] {sessions} session(s) would be deleted")
    else:
        console.print(
            f"[bold green]Purged:[/] sessions={sessions} "
            f"idempotency={idempotency} rate_windows={windows}"
        )


@cli.command("rotate-vault-key")
@click.option(
    "--old-secret-key",
    envvar="HARNESS_OLD_SECRET_KEY",
    required=True,
    help="Current key material used to decrypt existing vaults.",
)
@click.option(
    "--new-secret-key",
    envvar="HARNESS_NEW_SECRET_KEY",
    required=True,
    help="New active key material.",
)
@click.option("--old-key-id", default="v1", show_default=True)
@click.option("--new-key-id", default="v2", show_default=True)
@click.option("--batch-size", default=100, show_default=True, type=int)
@click.option("--dry-run", is_flag=True, default=False)
def rotate_vault_key_command(
    old_secret_key: str,
    new_secret_key: str,
    old_key_id: str,
    new_key_id: str,
    batch_size: int,
    dry_run: bool,
) -> None:
    """Re-encrypt all session vaults from old key to new key."""
    settings = load_settings()
    old_cipher = VaultCipher(old_secret_key, key_id=old_key_id)
    new_cipher = VaultCipher(new_secret_key, key_id=new_key_id)

    async def _run():
        storage = PostgresStorage(
            dsn=settings.postgres.dsn, min_pool_size=1, max_pool_size=2
        )
        await storage.initialize()
        try:
            rotation = VaultKeyRotation(storage, old_cipher, new_cipher)
            return await rotation.run(batch_size=batch_size, dry_run=dry_run)
        finally:
            await storage.close()

    result = asyncio.run(_run())
    console.print(
        f"[bold green]Vault rotation[/] dry_run={result.dry_run} "
        f"scanned={result.scanned} rotated={result.rotated} "
        f"skipped={result.skipped} conflicts={result.conflicts} failed={result.failed}"
    )
    for error in result.errors[:10]:
        console.print(f"[red]{error}[/]")


@cli.command()
@click.argument("prompt")
@click.option("--agent", "agent_id", default=None, help="Bind a registered AgentSpec id.")
@click.option("--agent-version", default=None, help="AgentSpec version (default: latest).")
@click.option(
    "--role",
    "roles",
    multiple=True,
    help="Role for AgentSpec required_roles checks (repeatable; default: user).",
)
@click.option("--model", default=None, help="Override model name (legacy sessions only).")
@click.option("--tenant", default="default", show_default=True, help="Tenant id.")
@click.option("--user", "user_id", default="anonymous", show_default=True, help="User id.")
@click.option("--json-output", is_flag=True, default=False, help="Print raw JSON run state.")
def run(
    prompt: str,
    agent_id: str | None,
    agent_version: str | None,
    roles: tuple[str, ...],
    model: str | None,
    tenant: str,
    user_id: str,
    json_output: bool,
) -> None:
    """Execute a single prompt against the configured harness runtime."""
    if agent_version and not agent_id:
        raise click.UsageError("--agent-version requires --agent")
    if agent_id and model:
        raise click.UsageError("--model cannot be combined with --agent")

    settings = load_settings()

    async def _exec() -> dict:
        # A one-shot CLI run must not become a background worker that steals
        # async runs from the deployment queue.
        cli_settings = replace(
            settings, worker_enabled=False, maintenance_enabled=False
        )
        container = build_container(cli_settings)
        await container.startup()
        try:
            session = Session(
                tenant_id=tenant,
                user_id=user_id,
                title="CLI Session",
            )
            with tenant_context(tenant):
                if agent_id:
                    try:
                        registry = await container.agent_catalog.load()
                        grants = await container.storage.list_tenant_agent_grants(
                            tenant
                        )
                        policy = TenantAgentPolicy.from_grants(grants)
                        selected_version = agent_version
                        if selected_version is None:
                            visible = policy.visible_versions(
                                agent_id, [spec.version for spec in registry.versions(agent_id)]
                            )
                            if visible:
                                selected_version = visible[-1]
                        spec = registry.get(agent_id, selected_version)
                        if not policy.is_allowed(spec.agent_id, spec.version):
                            raise click.ClickException(
                                f"Agent '{spec.agent_id}@{spec.version}' is not "
                                f"allowed for tenant '{tenant}'"
                            )
                        resolved = resolve_agent_spec(
                            spec,
                            tool_registry=container.tool_registry,
                            session_roles=roles or ("user",),
                            default_model=container.provider.default_model,
                        )
                    except HarnessError as exc:
                        raise click.ClickException(exc.message) from exc
                    session = Session(
                        tenant_id=tenant,
                        user_id=user_id,
                        title=spec.description or spec.agent_id,
                        user_roles=tuple(roles) or ("user",),
                        **resolved.session_fields(),
                    )
                session = await container.storage.create_session(session)
                state = await container.runtime.run_and_return(
                    session_id=session.session_id,
                    user_input=prompt,
                    model=None if agent_id else model,
                )
                return state.to_dict()
        finally:
            await container.shutdown()

    result = asyncio.run(_exec())
    if json_output:
        click.echo(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        console.print(f"[bold cyan]Run ID:[/] {result['run_id']}  [bold]Status:[/] {result['status']}")
        if result.get("final_output"):
            console.print(result["final_output"])
        elif result.get("error_message"):
            console.print(f"[bold red]Error:[/] {result['error_message']}")


@cli.command()
def doctor() -> None:
    """Inspect active configuration and check storage connectivity."""
    settings = load_settings()

    async def _storage_check() -> tuple[bool, str]:
        if settings.storage_backend == "memory":
            return True, "memory backend (no external check)"
        storage = PostgresStorage(
            dsn=settings.postgres.dsn,
            app_dsn=settings.postgres.app_dsn or None,
            min_pool_size=1,
            max_pool_size=2,
        )
        try:
            await storage.initialize()
            return await storage.healthcheck(), "postgres"
        except Exception as exc:
            return False, f"{type(exc).__name__}: {exc}"
        finally:
            await storage.close()

    ok, storage_detail = asyncio.run(_storage_check())
    vault = "enabled" if (
        settings.runtime.secret_key
        or settings.runtime.kms_url
        or settings.runtime.kms_aws_key_id
    ) else "disabled"

    table = Table(title="Agent Harness Configuration")
    table.add_column("Setting", style="cyan")
    table.add_column("Value", style="white")
    table.add_row("Environment", settings.env)
    table.add_row("Provider", settings.provider)
    table.add_row("OpenAI Base URL", settings.openai.base_url)
    table.add_row("Model", settings.openai.model)
    table.add_row("Storage Backend", settings.storage_backend)
    table.add_row("Storage Health", f"{'ok' if ok else 'FAILED'} ({storage_detail})")
    table.add_row("Auth Required", str(settings.auth_required))
    table.add_row(
        "Platform Admin Role", settings.platform_admin_role
    )
    table.add_row(
        "RLS App DSN", "configured" if settings.postgres.app_dsn else "owner connection"
    )
    table.add_row("Worker Enabled", str(settings.worker_enabled))
    table.add_row("Worker Concurrency", str(settings.worker_concurrency))
    table.add_row("Max Steps", str(settings.runtime.max_steps))
    table.add_row("Max Total Tokens", str(settings.runtime.max_total_tokens))
    table.add_row("PII Redaction", str(settings.runtime.enable_pii_redaction))
    table.add_row("Vault Encryption", vault)
    table.add_row("HITL High-Risk Gate", str(settings.runtime.require_approval_for_high_risk))
    table.add_row("Approval Timeout", f"{settings.runtime.approval_timeout_seconds}s")
    console.print(table)
    if not ok:
        raise click.ClickException("storage connectivity check failed")


@cli.command("rls-setup")
@click.option("--role", required=True, help="Restricted PostgreSQL role name.")
@click.option("--password", required=True, help="Password for the role.")
@click.option("--schema", default="public", show_default=True)
def rls_setup(role: str, password: str, schema: str) -> None:
    """Create/update a non-owner role for PostgreSQL RLS."""
    settings = load_settings()
    asyncio.run(setup_rls_role(settings.postgres.dsn, role, password, schema=schema))
    console.print(
        f"[green]RLS role ready[/] {role} (schema={schema}); "
        f"set HARNESS_POSTGRES_APP_DSN to use it."
    )


if __name__ == "__main__":
    cli()
