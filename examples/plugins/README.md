# Tool Plugin Example

This directory shows the base-only plugin contract. A plugin is any Python
package that exports `ToolSpec` objects via an entry point.

```toml
[project.entry-points."agent_harness.tools"]
my_tools = "my_package.tools:get_tools"
```

`get_tools()` can return a `ToolSpec` or a list of `ToolSpec` objects. The
harness registers them when `HARNESS_PLUGINS_ENABLED=true`.

Run the harness from a virtualenv where the plugin package is installed:

```bash
pip install -e examples/plugins
HARNESS_PLUGINS_ENABLED=true harness serve
```

The plugin does not need to modify the harness source. Per-session
`allowed_tools`, RBAC (`required_roles`), risk levels and HITL still apply.
