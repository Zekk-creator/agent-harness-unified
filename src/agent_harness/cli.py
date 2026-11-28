"""Command-line interface for operating Agent Harness."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import click
import uvicorn
from rich.console import Console
from rich.table import Table

from agent_harness.config import load_settings
from agent_harness.core.types import Session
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


@cli.command()
@click.argument("prompt")
@click.option("--model", default=None, help="Override model name.")
@click.option("--json-output", is_flag=True, default=False, help="Print raw JSON run state.")
def run(prompt: str, model: str | None, json_output: bool) -> None:
    """Execute a single prompt against the configured harness runtime."""
    settings = load_settings()

    async def _exec() -> dict:
        container = build_container(settings)
        await container.startup()
        try:
            session = await container.storage.create_session(Session(title="CLI Session"))
            state = await container.runtime.run_and_return(
                session_id=session.session_id,
                user_input=prompt,
                model=model,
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
    table = Table(title="Agent Harness Configuration")
    table.add_column("Setting", style="cyan")
    table.add_column("Value", style="white")
    table.add_row("Environment", settings.env)
    table.add_row("Provider", settings.provider)
    table.add_row("OpenAI Base URL", settings.openai.base_url)
    table.add_row("Model", settings.openai.model)
    table.add_row("Storage Backend", settings.storage_backend)
    table.add_row("Max Steps", str(settings.runtime.max_steps))
    table.add_row("Max Total Tokens", str(settings.runtime.max_total_tokens))
    table.add_row("PII Redaction", str(settings.runtime.enable_pii_redaction))
    table.add_row(
        "Vault Encryption", "enabled" if settings.runtime.secret_key else "disabled"
    )
    table.add_row("HITL High-Risk Gate", str(settings.runtime.require_approval_for_high_risk))
    console.print(table)


if __name__ == "__main__":
    cli()
