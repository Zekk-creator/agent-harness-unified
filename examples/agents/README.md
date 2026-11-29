# AgentSpec Example

This directory shows the base-only agent contract. A business package exports
`AgentSpec` objects; the harness validates and pins them at session creation.

```toml
[project.entry-points."agent_harness.agents"]
ops = "my_package.ops_agent:get_agents"
```

`get_agents()` can return an `AgentSpec` or a list of them. The harness loads
entry points at startup; install the business package in the same virtualenv:

```bash
pip install -e examples/agents
harness serve
```

Create a session bound to the spec:

```bash
curl -X POST http://localhost:8000/v1/sessions \
  -H "Content-Type: application/json" \
  -d '{"agent_id":"ops-copilot","agent_version":"1","user_roles":["ops"]}'
```

Discover registered agents (read-only, no prompts):

```bash
curl http://localhost:8000/v1/agents
curl http://localhost:8000/v1/agents/ops-copilot
```

Or run once from the CLI:

```bash
harness run --agent ops-copilot --role ops "Calculate 2+2"
```

Tenant allowlist and snapshot audit:

```bash
harness set-agent-policy --tenant acme --agent ops-copilot --version 1
harness show-agent-policy --tenant acme
curl http://localhost:8000/v1/sessions/{session_id}/agent
```

Publish a DB-backed spec (immutable version):

```bash
curl -X POST http://localhost:8000/v1/admin/agents \
  -H "Content-Type: application/json" \
  -d @agent-spec.json

curl http://localhost:8000/v1/admin/agents
curl -X POST http://localhost:8000/v1/admin/agents/ops-copilot/2/disable
```

Semantics:

- `agent_version` omitted → newest registered version; the session then pins it.
- Prompt, tool allowlist, model/temperature and budget come from the spec;
  request-level `model`/`temperature` overrides are rejected for bound sessions.
- `tools` must exist in the running registry; unknown tools fail at session creation.
- `required_roles` is any-of and checked against the caller's roles.
- Spec limits can only tighten platform limits; the runtime takes the minimum.
- Sessions without `agent_id` keep the legacy inline prompt/tools behavior.
