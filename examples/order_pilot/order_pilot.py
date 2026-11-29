"""Trusted registration metadata and business policy for the order pilot."""

import re
from collections.abc import AsyncIterator
from contextlib import aclosing
from dataclasses import replace
from itertools import takewhile

from pydantic import BaseModel, ConfigDict, Field

from agent_harness import AgentLimits, AgentSpec, ToolSpec
from agent_harness.core.errors import GuardrailViolationError
from agent_harness.core.middleware import Middleware, MiddlewareContext
from agent_harness.core.types import Message, Role, ToolCall
from agent_harness.providers.base import ModelChunk, ModelRequest
from agent_harness.providers.openai_compat import OpenAICompatProvider

ORDER_ID = re.compile(r"(?<![A-Z0-9-])DEMO-[0-9]{3}(?![A-Z0-9-])")
TOOL_IMAGE = "harness-order-pilot:local"
EXECUTION_ROLE = "pilot-customer"


class OrderArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(pattern=r"^DEMO-[0-9]{3}$", description="Exact supplied order ID.")


LOOKUP = ToolSpec(
    name="lookup_order",
    description="Read one synthetic order owned by the authenticated tenant and user.",
    args_schema=OrderArgs,
    sandbox_image=TOOL_IMAGE,
    required_roles=(EXECUTION_ROLE,),
    timeout_seconds=5,
    max_retries=0,
)

SPEC = AgentSpec(
    agent_id="order-pilot",
    version="1",
    system_prompt=(
        "You are a read-only order assistant. Call lookup_order exactly once with the order ID "
        "in the current request. Use tool facts verbatim. On tool failure, return TEMPORARY_ERROR "
        "with the order ID and null status. Return only a JSON object with outcome, order_id, "
        "and status. Do not retry a failed tool."
    ),
    tools=(LOOKUP.name,),
    required_roles=(EXECUTION_ROLE,),
    temperature=0,
    limits=AgentLimits(max_steps=3, run_timeout_seconds=40),
    output_schema={
        "type": "object",
        "properties": {
            "outcome": {"enum": ["FOUND", "NOT_FOUND", "TEMPORARY_ERROR"]},
            "order_id": {"type": "string", "pattern": "^DEMO-[0-9]{3}$"},
            "status": {"enum": ["SHIPPED", "PACKING", "DELIVERED", None]},
        },
        "required": ["outcome", "order_id", "status"],
        "additionalProperties": False,
        "if": {"properties": {"outcome": {"const": "FOUND"}}},
        "then": {"properties": {"status": {"type": "string"}}},
        "else": {"properties": {"status": {"type": "null"}}},
    },
)


def order_id_from_request(text: str) -> str | None:
    order_ids = set(ORDER_ID.findall(text.upper()))
    return next(iter(order_ids)) if len(order_ids) == 1 else None


class OrderProvider(OpenAICompatProvider):
    """Require the lookup before narration and disallow a second lookup."""

    async def stream(self, request: ModelRequest) -> AsyncIterator[ModelChunk]:
        current_turn = takewhile(lambda msg: msg.role != Role.USER, reversed(request.messages))
        queried = any(msg.role == Role.TOOL and msg.name == LOOKUP.name for msg in current_turn)
        tool_choice = "none" if queried else {
            "type": "function", "function": {"name": LOOKUP.name},
        }
        request = replace(request, extra_body={**request.extra_body, "tool_choice": tool_choice})
        async with aclosing(super().stream(request)) as chunks:
            async for chunk in chunks:
                yield chunk


class OrderPolicy(Middleware):
    """Enforce the tool sequence and argument in the dedicated order pilot."""

    async def after_model(self, ctx: MiddlewareContext, message: Message) -> Message:
        tools = [call.name for call in message.tool_calls]
        if tools != ([LOOKUP.name] if ctx.step == 1 else []):
            raise GuardrailViolationError("Order lookup must run once before the final answer")
        return message

    async def before_tool(self, ctx: MiddlewareContext, tool_call: ToolCall) -> ToolCall:
        supplied = order_id_from_request(ctx.run_state.input_text)
        if tool_call.name == LOOKUP.name and (
            supplied is None or tool_call.arguments.get("order_id") != supplied
        ):
            raise GuardrailViolationError("Order tool must use the order ID supplied in this run")
        return tool_call
