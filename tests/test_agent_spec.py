"""AgentSpec contract: validation, registry, resolution, and HTTP binding."""

from __future__ import annotations

import json
import time
import unittest
from unittest.mock import patch

from click.testing import CliRunner
from fastapi.testclient import TestClient

from agent_harness.cli import cli
from agent_harness.config import HarnessSettings, RuntimeSettings
from agent_harness.core.engine import AgentRuntime
from agent_harness.core.errors import (
    AgentSpecError,
    AgentSpecNotFoundError,
    AgentSpecRoleDeniedError,
    BudgetExceededError,
)
from agent_harness.core.spec import (
    AgentLimits,
    AgentSpec,
    AgentSpecRegistry,
    load_agent_specs,
    resolve_agent_spec,
)
from agent_harness.core.types import RunState, ToolCall
from agent_harness.providers.base import ModelResponse
from agent_harness.providers.mock import MockProvider
from agent_harness.server.app import create_app
from agent_harness.server.deps import build_container
from agent_harness.storage.memory import InMemoryStorage
from agent_harness.tools.builtins import create_default_tools
from agent_harness.tools.registry import ToolRegistry


def _spec(**overrides):
    payload = {
        "agent_id": "ops-copilot",
        "version": "1",
        "system_prompt": "You are an operations assistant.",
        "tools": ("calculator",),
        "required_roles": ("ops",),
        "model": "spec-model",
        "temperature": 0.7,
        "limits": AgentLimits(max_steps=3, max_total_tokens=9000),
    }
    payload.update(overrides)
    return AgentSpec(**payload)


class TestAgentSpecValidation(unittest.TestCase):
    def test_roundtrip_and_fingerprint_are_stable(self) -> None:
        spec = _spec(metadata={"team": "ops", "nested": {"a": 1}})
        restored = AgentSpec.from_dict(spec.to_dict())
        self.assertEqual(restored.to_dict(), spec.to_dict())
        self.assertEqual(restored.fingerprint, spec.fingerprint)
        self.assertEqual(len(spec.fingerprint), 64)

    def test_invalid_specs_are_rejected(self) -> None:
        with self.assertRaises(AgentSpecError):
            _spec(agent_id="bad id")
        with self.assertRaises(AgentSpecError):
            _spec(system_prompt="  ")
        with self.assertRaises(AgentSpecError):
            _spec(tools=("calculator", "calculator"))
        with self.assertRaises(AgentSpecError):
            _spec(temperature=3)
        with self.assertRaises(AgentSpecError):
            _spec(limits=AgentLimits(max_steps=0))

    def test_limits_and_snapshot(self) -> None:
        spec = _spec()
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        resolved = resolve_agent_spec(
            spec, tool_registry=registry, session_roles=("ops",)
        )
        self.assertEqual(resolved.model, "spec-model")
        self.assertEqual(resolved.temperature, 0.7)
        self.assertEqual(resolved.limits, {"max_steps": 3, "max_total_tokens": 9000})
        self.assertEqual(resolved.snapshot()["spec"]["agent_id"], "ops-copilot")
        self.assertEqual(len(resolved.snapshot_hash), 64)


class TestAgentSpecRegistry(unittest.TestCase):
    def test_register_lookup_and_latest(self) -> None:
        registry = AgentSpecRegistry()
        registry.register(_spec(version="1"))
        registry.register(_spec(version="2", model="spec-model-v2"))
        self.assertEqual(registry.latest_version("ops-copilot"), "2")
        self.assertEqual(registry.get("ops-copilot").version, "2")
        self.assertEqual(registry.get("ops-copilot", "1").model, "spec-model")
        self.assertEqual(len(registry), 2)
        with self.assertRaises(AgentSpecError):
            registry.register(_spec(version="1"))
        with self.assertRaises(AgentSpecNotFoundError):
            registry.get("ops-copilot", "9")
        with self.assertRaises(AgentSpecNotFoundError):
            registry.get("missing")

    def test_resolution_rejects_unknown_tool_and_missing_role(self) -> None:
        registry = ToolRegistry()
        registry.register_many(create_default_tools())
        with self.assertRaises(AgentSpecError) as unknown:
            resolve_agent_spec(
                _spec(tools=("does_not_exist",)),
                tool_registry=registry,
                session_roles=("ops",),
            )
        self.assertEqual(unknown.exception.code, "AGENT_SPEC_UNKNOWN_TOOL")
        with self.assertRaises(AgentSpecRoleDeniedError) as denied:
            resolve_agent_spec(
                _spec(), tool_registry=registry, session_roles=("user",)
            )
        self.assertEqual(denied.exception.code, "AGENT_SPEC_ROLE_DENIED")

    def test_entry_point_loader(self) -> None:
        class _Entry:
            name = "ops"

            @staticmethod
            def load():
                return _spec()

        with patch("agent_harness.core.spec.entry_points") as mocked:
            mocked.return_value.select.return_value = [_Entry()]
            specs = load_agent_specs()
        self.assertEqual([item.agent_id for item in specs], ["ops-copilot"])


class TestBudgetCaps(unittest.TestCase):
    def test_platform_cap_wins_over_spec_budget(self) -> None:
        runtime = AgentRuntime(
            provider=MockProvider(),
            storage=InMemoryStorage(),
            tool_registry=ToolRegistry(),
            runtime_settings=RuntimeSettings(max_steps=2),
        )
        run_state = RunState(budget={"max_steps": 50}, current_step=2)
        with self.assertRaises(BudgetExceededError) as raised:
            runtime._check_budgets(run_state, time.monotonic())
        self.assertEqual(raised.exception.details["max_steps"], 2)


class TestAgentSpecOutputContract(unittest.TestCase):
    def test_valid_output_schema_is_serialized_and_validated(self) -> None:
        spec = AgentSpec(
            agent_id="typed-output",
            system_prompt="Return JSON.",
            output_schema={
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"],
                "additionalProperties": False,
            },
        )
        restored = AgentSpec.from_dict(spec.to_dict())
        self.assertEqual(restored.output_schema, spec.output_schema)

    def test_invalid_output_schema_is_rejected_early(self) -> None:
        with self.assertRaises(AgentSpecError):
            AgentSpec(
                agent_id="bad-output",
                system_prompt="Return JSON.",
                output_schema={"type": "nonsense"},
            )


class TestAgentSpecHTTP(unittest.TestCase):
    def setUp(self) -> None:
        self.provider = MockProvider()
        self.storage = InMemoryStorage()
        self.registry = AgentSpecRegistry()
        self.registry.register(_spec(version="1"))
        self.registry.register(_spec(version="2", model="spec-model-v2"))
        container = build_container(
            settings=HarnessSettings(
                storage_backend="memory", provider="mock", worker_enabled=False
            ),
            storage=self.storage,
            provider=self.provider,
            agent_registry=self.registry,
        )
        self.container = container
        self.client = TestClient(create_app(container))

    def create_session(self, **payload):
        body = {"user_roles": ["ops"]}
        body.update(payload)
        return self.client.post("/v1/sessions", json=body)

    def test_session_pins_default_model_and_checks_output_contract(self) -> None:
        self.registry.register(_spec(
            version="3", model=None, output_schema={
                "type": "object", "properties": {"answer": {"type": "string"}},
                "required": ["answer"], "additionalProperties": False,
            },
        ))
        session = self.create_session(agent_id="ops-copilot", agent_version="3").json()
        original_model = self.provider.default_model
        self.provider.default_model = "upgraded-model"

        for content, status, error in [
            ("plain text", "failed", "MODEL_OUTPUT_INVALID"),
            ('{"answer":42}', "failed", "MODEL_OUTPUT_INVALID"),
            ('{"answer":"valid"}', "completed", None),
        ]:
            self.provider.enqueue(ModelResponse(content=content))
            response = self.client.post("/v1/runs", json={
                "session_id": session["session_id"], "input": "go",
            })
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(response.json()["status"], status)
            self.assertEqual(response.json()["error_code"], error)
            self.assertEqual(self.provider.recorded_requests[-1].model, original_model)

    def test_session_pins_spec_and_run_uses_its_model(self) -> None:
        response = self.create_session(agent_id="ops-copilot", agent_version="1")
        self.assertEqual(response.status_code, 201)
        session = response.json()
        self.assertEqual(session["agent_id"], "ops-copilot")
        self.assertEqual(session["agent_version"], "1")
        self.assertEqual(session["system_prompt"], "You are an operations assistant.")
        self.assertEqual(session["allowed_tools"], ["calculator"])
        self.assertEqual(len(session["agent_spec_hash"]), 64)

        loaded = self.client.get(f"/v1/sessions/{session['session_id']}").json()
        self.assertEqual(loaded["agent_spec_hash"], session["agent_spec_hash"])

        self.provider.enqueue(ModelResponse(content="done", finish_reason="stop"))
        run = self.client.post(
            "/v1/runs",
            json={"session_id": session["session_id"], "input": "hello"},
        )
        self.assertEqual(run.status_code, 200)
        self.assertEqual(run.json()["status"], "completed")
        request = self.provider.recorded_requests[-1]
        self.assertEqual(request.model, "spec-model")
        self.assertAlmostEqual(request.temperature, 0.7)

    def test_latest_version_and_override_denied(self) -> None:
        session = self.create_session(agent_id="ops-copilot").json()
        self.assertEqual(session["agent_version"], "2")
        self.provider.enqueue(ModelResponse(content="done", finish_reason="stop"))
        headers = {"Idempotency-Key": "spec-override-1"}
        run = self.client.post(
            "/v1/runs",
            json={
                "session_id": session["session_id"],
                "input": "hello",
                "model": "request-model",
            },
            headers=headers,
        )
        self.assertEqual(run.status_code, 400)
        self.assertEqual(run.json()["error"]["code"], "AGENT_SPEC_OVERRIDE_DENIED")

        temp = self.client.post(
            "/v1/runs",
            json={"session_id": session["session_id"], "input": "hello", "temperature": 0.1},
            headers=headers,
        )
        self.assertEqual(temp.status_code, 400)
        self.assertEqual(temp.json()["error"]["code"], "AGENT_SPEC_OVERRIDE_DENIED")

    def test_role_and_lookup_errors(self) -> None:
        denied = self.create_session(
            agent_id="ops-copilot", user_roles=["user"]
        )
        self.assertEqual(denied.status_code, 403)
        self.assertEqual(denied.json()["error"]["code"], "AGENT_SPEC_ROLE_DENIED")

        missing = self.create_session(agent_id="ops-copilot", agent_version="9")
        self.assertEqual(missing.status_code, 404)
        self.assertEqual(missing.json()["error"]["code"], "AGENT_SPEC_NOT_FOUND")

        version_only = self.create_session(agent_version="1")
        self.assertEqual(version_only.status_code, 400)
        self.assertEqual(version_only.json()["error"]["code"], "AGENT_SPEC_INVALID")

    def test_unknown_tool_is_rejected_at_session_creation(self) -> None:
        self.registry.register(_spec(agent_id="broken", tools=("nope",)))
        response = self.create_session(agent_id="broken")
        self.assertEqual(response.status_code, 400)
        self.assertEqual(
            response.json()["error"]["code"], "AGENT_SPEC_UNKNOWN_TOOL"
        )

    def test_spec_budget_is_enforced(self) -> None:
        self.registry.register(
            _spec(
                agent_id="tight-budget",
                required_roles=(),
                limits=AgentLimits(max_steps=1),
            )
        )
        session = self.create_session(agent_id="tight-budget").json()
        self.provider.enqueue(
            ModelResponse(
                tool_calls=[
                    ToolCall(
                        id="call-1",
                        name="calculator",
                        arguments={"expression": "1+1"},
                    )
                ],
                finish_reason="tool_calls",
            )
        )
        run = self.client.post(
            "/v1/runs",
            json={"session_id": session["session_id"], "input": "loop"},
        ).json()
        self.assertEqual(run["status"], "failed")
        self.assertEqual(run["error_code"], "BUDGET_EXCEEDED")

    def test_async_run_resolves_spec_model_and_temperature(self) -> None:
        session = self.create_session(agent_id="ops-copilot").json()
        queued = self.client.post(
            "/v1/runs/async",
            json={"session_id": session["session_id"], "input": "async"},
        )
        self.assertEqual(queued.status_code, 202)
        body = queued.json()
        self.assertEqual(body["status"], "pending")
        self.assertEqual(body["model"], "spec-model-v2")
        self.assertAlmostEqual(body["temperature"], 0.7)

    def test_agent_discovery_endpoints(self) -> None:
        listing = self.client.get("/v1/agents")
        self.assertEqual(listing.status_code, 200)
        agents = listing.json()["agents"]
        ops = [item for item in agents if item["agent_id"] == "ops-copilot"]
        self.assertEqual([item["version"] for item in ops], ["1", "2"])
        self.assertEqual([item["latest"] for item in ops], [False, True])
        self.assertNotIn("system_prompt", ops[0])
        self.assertNotIn("metadata", ops[0])
        self.assertEqual(len(ops[0]["fingerprint"]), 64)

        detail = self.client.get("/v1/agents/ops-copilot").json()
        self.assertEqual(detail["latest_version"], "2")
        self.assertEqual(len(detail["versions"]), 2)

        pinned = self.client.get("/v1/agents/ops-copilot", params={"version": "1"}).json()
        self.assertEqual(pinned["agent"]["version"], "1")
        self.assertFalse(pinned["agent"]["latest"])

        missing = self.client.get("/v1/agents/missing")
        self.assertEqual(missing.status_code, 404)
        self.assertEqual(missing.json()["error"]["code"], "AGENT_SPEC_NOT_FOUND")

    def test_legacy_session_without_spec_still_works(self) -> None:
        response = self.client.post(
            "/v1/sessions",
            json={"title": "legacy", "allowed_tools": ["calculator"]},
        )
        self.assertEqual(response.status_code, 201)
        session = response.json()
        self.assertIsNone(session["agent_id"])
        self.assertIsNone(session["agent_version"])
        self.provider.enqueue(ModelResponse(content="legacy-done", finish_reason="stop"))
        run = self.client.post(
            "/v1/runs",
            json={
                "session_id": session["session_id"],
                "input": "hi",
                "model": "legacy-model",
                "temperature": 0.5,
            },
        ).json()
        self.assertEqual(run["status"], "completed")
        request = self.provider.recorded_requests[-1]
        self.assertEqual(request.model, "legacy-model")
        self.assertAlmostEqual(request.temperature, 0.5)


class TestCLIAgentSpec(unittest.TestCase):
    def _invoke(self, args: list[str]):
        return CliRunner().invoke(
            cli,
            ["run", *args],
            env={
                "HARNESS_STORAGE_BACKEND": "memory",
                "HARNESS_PROVIDER": "mock",
                "HARNESS_WORKER_ENABLED": "false",
                "HARNESS_MAINTENANCE_ENABLED": "false",
                "HARNESS_AUTH_REQUIRED": "false",
            },
        )

    def test_cli_runs_with_bound_agent_spec(self) -> None:
        with patch(
            "agent_harness.server.deps.load_agent_specs", return_value=[_spec()]
        ):
            result = self._invoke(
                ["--agent", "ops-copilot", "--role", "ops", "--json-output", "hello"]
            )
        self.assertEqual(result.exit_code, 0, result.output)
        payload = json.loads(result.output)
        self.assertEqual(payload["status"], "completed")
        self.assertEqual(payload["model"], "spec-model")
        self.assertAlmostEqual(payload["temperature"], 0.7)

    def test_cli_rejects_missing_role_and_model_override(self) -> None:
        with patch(
            "agent_harness.server.deps.load_agent_specs", return_value=[_spec()]
        ):
            denied = self._invoke(["--agent", "ops-copilot", "hello"])
        self.assertNotEqual(denied.exit_code, 0)
        self.assertIn("requires one of roles", denied.output)

        override = self._invoke(
            ["--agent", "ops-copilot", "--role", "ops", "--model", "x", "hello"]
        )
        self.assertEqual(override.exit_code, 2)
        self.assertIn("cannot be combined", override.output)


if __name__ == "__main__":
    unittest.main()
