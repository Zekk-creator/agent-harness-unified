"""Example plugin: a generic echo tool.

Package this module and expose an entry point:

    [project.entry-points."agent_harness.tools"]
    echo = "my_package.echo_tool:get_tools"
"""

from __future__ import annotations

from agent_harness import ToolContext, tool


@tool(name="echo", description="Echo text back to the model.")
async def echo(text: str, ctx: ToolContext) -> str:
    return text
