"""Example plugin: a generic echo tool.

Package this module and expose an entry point:

    [project.entry-points."agent_harness.tools"]
    echo = "echo_tool:get_tools"
"""

from __future__ import annotations

from pydantic import BaseModel

from agent_harness import ToolContext, ToolSpec, tool


class EchoArgs(BaseModel):
    text: str


@tool(name="echo", description="Echo text back to the model.", args_schema=EchoArgs)
async def echo(args: EchoArgs, ctx: ToolContext) -> str:
    return args.text


def get_tools() -> list[ToolSpec]:
    return [echo]
