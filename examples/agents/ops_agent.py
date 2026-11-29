"""Example AgentSpec for business packages.

Package this module and expose an entry point:

    [project.entry-points."agent_harness.agents"]
    ops = "my_package.ops_agent:OPS_AGENT"

The harness validates it against the installed tool registry and pins the
resolved snapshot when a session is created with ``agent_id``.
"""

from __future__ import annotations

from agent_harness import AgentLimits, AgentSpec

OPS_AGENT = AgentSpec(
    agent_id="ops-copilot",
    version="1",
    description="Operations assistant for calculator/clock questions.",
    system_prompt=(
        "You are an operations assistant. Use the provided tools when they help, "
        "and state assumptions explicitly."
    ),
    tools=("calculator", "utc_clock"),
    required_roles=("ops",),
    model=None,  # inherit the deployment's default model
    temperature=0.2,
    limits=AgentLimits(max_steps=6, max_total_tokens=12000, run_timeout_seconds=120),
    metadata={"team": "platform", "tier": "internal"},
)


def get_agents() -> list[AgentSpec]:
    """Entry point callable; may also export OPS_AGENT directly."""
    return [OPS_AGENT]
