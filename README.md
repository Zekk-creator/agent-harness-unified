# Agent Harness — 统一 Agent 运行时底座

由两个底座合并而来：保留 **FastAPI + SSE + PostgreSQL + Docker** 的应用壳，
并移植运行时内核的 **工具治理、PII 双向还原与加密落盘、死循环熔断、摘要压缩、工件卸载与高危操作防重复执行**。

## 核心能力

- **AgentSpec 契约**：业务提交不可变、版本化 `AgentSpec`（prompt/tools/model/roles/预算），
  底座校验、解析并在 Session 固定快照；支持 entry point + DB 目录、租户级 allowlist 与会话快照审计；
  未绑定 AgentSpec 的会话保持旧的 inline 配置。
- **执行模型**：Session（会话）+ Run（单次任务）分离；ReAct 循环，支持 SSE 流式输出与断点恢复。
- **有界执行**：单轮步数、累计 token、墙钟超时；连续相同工具+参数的死循环指纹熔断（`LOOP_DETECTED`）。
- **可取消与配额**：`POST /v1/runs/{id}/cancel` 协作式取消（含 `run.cancelled` 事件）；
  按租户限制并发 run、每分钟请求数和每日 token，超限返回 `429`。
- **API 幂等**：`POST /v1/runs` / `/v1/runs/stream` 支持 `Idempotency-Key`，
  同 key 同 payload 复用同一个 run，terminal 流会 replay 事件；不同 payload 返回 `409`。
- **后台 Worker**：`POST /v1/runs/async` 只入队，worker 通过 DB 租约抢占 `PENDING` run，
  API 进程重启/多副本不会丢任务；租约过期可被其他 worker 回收，claim 轮换 fencing token，
  旧 worker 无法覆盖新 owner 的 run 状态；生命周期/tool 事件落 `harness_run_events`，
  可通过 `GET /v1/runs/{id}/events` 或 `/events/stream` replay（不含 token.delta）。
- **数据生命周期**：消息游标分页、会话级级联删除、`harness purge` 保留期清理。
- **可靠性**：worker 租约 heartbeat/fencing、幂等/限流记录后台清理、审批后台过期、
  审批创建/决策 Webhook 通知（best-effort）；消息带 `run_id`，重跑按 run 级上下文重建历史。
- **租户隔离**：关键 storage 查询带 tenant 条件；PostgreSQL RLS 策略作为第二道防线；
  KMS 支持 HTTP 密钥服务与 AWS KMS envelope 加密。
- **开发者体验**：Python SDK、entry-point 工具插件示例、负载/混沌测试回归。
- **指标**：`GET /metrics` 暴露 Prometheus 文本指标（HTTP、run、tool、token、配额拒绝、
  worker 抢占、幂等 replay），无第三方依赖。
- **用户级身份**：JWT/OIDC 验签，tenant/user/roles 来自 token claims；JWT 用户只能访问
  自己的会话，admin 角色可跨用户；可用 HS256 secret 或 OIDC JWKS。
- **审批流**：记录申请人/审批人，禁止自审，支持审批超时（`410 APPROVAL_EXPIRED`）
  与升级标记；`approver`/`admin` 角色可跨用户处理审批。
- **密钥轮换**：vault 密文带 `__key_id__`，支持 active/previous keyring 与
  `harness rotate-vault-key` 重加密；KMS 可通过通用 HTTP provider 接入。
- **OTel/告警**：可选 OTLP tracing（HTTP/run/LLM/tool span、traceparent 传播、
  httpx/LLM 出站调用）；附 Prometheus + Alertmanager + Grafana + Jaeger 的
  compose 观测栈、dashboard 与核心告警规则。
- **工具治理**：
  - Pydantic 参数模型强校验（类型/正则/默认值）；
  - 会话级 `allowed_tools` 最小权限白名单（`null` 表示不限制，兼容旧会话）；
  - `required_roles` RBAC；
  - 工具可读取只读 `ToolContext`（tenant/user/session/run/roles）；
  - 只有显式 `idempotent=True` 且非高危的工具才允许自动重试。
- **HITL 审批**：审批记录落库，支持并行高危调用的顺序审批；审批期间 run 保持 `WAITING_APPROVAL`，
  工具真正执行后才切 `RUNNING`，崩溃后可重试；已有 tool 响应的调用不会重复执行。
- **PII 双向还原**：会话级 vault，模型侧用 `[PHONE_1]` 等占位符，工具执行前还原，
  工具输出/assistant 输出再脱敏，最终回复还原；vault 落库，重启后可继续。
  启用 PII 网关时会自动注入“占位符是合法值、必须原样传递”的系统约定，
  避免模型把 `[PHONE_1]` 当成无效手机号而拒绝调用工具。
  `HARNESS_SECRET_KEY` 非空时，vault 以 Fernet 加密后落库；`final_output` 落库存占位符，
  在 `run_and_return` / API / CLI 出口统一还原。
- **高危操作防重复执行**：高危工具执行前先写 `harness_tool_invocations` 意图（started），
  结果落库后标记 succeeded/failed。崩溃恢复时：succeeded 复用缓存输出；started 不再执行，
  返回“结果未知”提示业务按 `ctx.idempotency_key` 核对；failed 不重试。
- **上下文工程**：工具调用配对安全的窗口裁剪、滚动摘要压缩、超长输出外部卸载 +
  `read_artifact` 分页读取。
- **可观测与审计**：trace span 落库、结构化审计中间件、分步 checkpoint。
- **工程化**：`uv` 管理、迁移脚本、Dockerfile、docker-compose、CLI、CI（lint/test/
  迁移双跑/Docker build）。

## 目录结构

```text
agent-harness-unified/
├── migrations/                  # 001–021（021 清理事件中历史输出和工具错误详情）；
│                                # 另有 harness_schema_migrations 由 migrate 自动创建/校验
├── src/agent_harness/
│   ├── config.py                # 环境变量 / .env 类型化配置
│   ├── cli.py                   # serve / migrate / run / doctor
│   ├── core/
│   │   ├── engine.py            # AgentRuntime：ReAct、预算、HITL、摘要、卸载
│   │   ├── spec.py              # AgentSpec / Registry / Resolver / 快照
│   │   ├── catalog.py           # 静态 entry point + DB Agent 目录合并
│   │   ├── types.py             # Session / RunState / Message / Approval / TraceSpan
│   │   ├── context.py           # 窗口裁剪 + 原子组 + 摘要触发
│   │   ├── pii.py               # PIIVault / PIISanitizer
│   │   ├── middleware.py        # PII 双向网关、策略护栏、审计
│   │   ├── errors.py            # 结构化异常（含 LOOP_DETECTED）
│   │   └── tracing.py           # span 采集并落库
│   ├── providers/               # OpenAI-compatible（流式/非流式、重试、退避）
│   ├── tools/                   # ToolSpec/@tool、ToolExecutor、read_artifact
│   ├── storage/                 # Postgres/内存后端（会话、run、消息、审批、trace、工件）
│   └── server/                  # FastAPI REST + SSE
├── examples/agents/             # AgentSpec entry point 示例
└── tests/                       # 含真实 PostgreSQL 集成、迁移跟踪/校验、并发与安全回归
```

## 快速开始

### Docker Compose

```bash
cp .env.example .env
# 填入 HARNESS_OPENAI_BASE_URL / HARNESS_OPENAI_API_KEY / HARNESS_OPENAI_MODEL
docker compose up --build -d
```

镜像使用 `uv.lock` 冻结依赖、以非 root 用户运行，并带健康检查；compose 会在 API 启动前
执行 `harness-migrate` 服务；已应用 migration 按 filename+checksum 记录在
`harness_schema_migrations`，重复启动只应用新增文件，已应用文件被修改会报错。

国内网络如果拉取 PyPI 超时，可以覆盖构建参数：

```bash
PYTHON_VERSION=3.12 \
PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple/ \
docker compose up --build -d
```

- 健康检查：`GET /healthz`
- 就绪探针：`GET /readyz`
- OpenAPI：`http://localhost:8000/docs`

### 本地运行

```bash
uv sync --extra dev
cp .env.example .env
uv run harness migrate --migrations-dir migrations
uv run harness serve --host 127.0.0.1 --port 8000
```

无数据库/无 Token 体验：

```bash
HARNESS_STORAGE_BACKEND=memory HARNESS_PROVIDER=mock uv run harness serve
```

## AgentSpec 契约

业务只提交不可变的 `AgentSpec`；底座负责校验、解析，并在 Session 上固定快照。

```python
from agent_harness import AgentLimits, AgentSpec

OPS_AGENT = AgentSpec(
    agent_id="ops-copilot",
    version="1",
    system_prompt="You are an operations assistant.",
    tools=("calculator", "utc_clock"),
    required_roles=("ops",),
    temperature=0.2,
    limits=AgentLimits(max_steps=6, max_total_tokens=12000),
)
```

通过 entry point 注册（`HARNESS_PLUGINS_ENABLED` 不影响 AgentSpec 加载）：

```toml
[project.entry-points."agent_harness.agents"]
ops = "my_package.ops_agent:OPS_AGENT"
```

创建会话时绑定：

```bash
curl -X POST http://localhost:8000/v1/sessions \
  -H "Content-Type: application/json" \
  -d '{"agent_id":"ops-copilot","agent_version":"1","user_roles":["ops"]}'
```

- `agent_version` 省略时使用租户可见的最后注册版本；会话随后固定该版本和解析后的快照；
- provider 仍由部署的 `HARNESS_PROVIDER` 决定，spec 可以声明 model id，省略时新会话固定创建当时的部署默认模型；
- 绑定 AgentSpec 的会话，prompt/tools/model/temperature/limits 来自 spec；请求级
  `model`/`temperature` 覆盖会返回 `AGENT_SPEC_OVERRIDE_DENIED`；
- `tools` 必须是运行中 registry 已注册的工具，否则会话创建失败；
- `required_roles` 是 any-of，按调用方角色校验；
- spec 预算只能收紧平台上限，运行时取两者最小值；
- 可选 `output_schema` 接受 JSON Schema Draft 2020-12。底座在完成前校验最终答复，不合格的输出返回 `MODEL_OUTPUT_INVALID`。业务提示词仍需说明输出格式。
- 未带 `agent_id` 的会话保持旧的 inline prompt/tools 行为；
- CLI 也可直接绑定：`harness run --agent ops-copilot --role ops "计算 2+2"`；
- 完整示例见 `examples/agents/`。

### 租户级白名单

租户没有策略行时保持 allow-all；首次 `set-agent-policy` 后该租户进入 allowlist 模式，
未列出的 Agent 在发现接口中不可见、创建会话返回 `403 AGENT_SPEC_TENANT_DENIED`。

```bash
# 允许所有版本：不传 --version
harness set-agent-policy --tenant acme --agent ops-copilot
# 只允许 v1/v2
harness set-agent-policy --tenant acme --agent ops-copilot --version 1 --version 2
harness show-agent-policy --tenant acme
harness clear-agent-policy --tenant acme
```

`--disable` 可保留行但拒绝访问；删除最后一行后恢复 allow-all。
`/v1/agents` 与 `/v1/agents/{id}` 会按租户策略过滤，未授权 Agent 返回 404。

### 会话快照审计

```bash
curl http://localhost:8000/v1/sessions/{session_id}/agent
```

返回该会话固定的 `agent_id`/`agent_version`/`agent_spec_hash` 及完整 `spec`/`resolved`
快照；legacy 会话返回 `{"agent": null}`。访问权限复用 session 的租户/用户校验。

### DB 目录与发布

AgentSpec 可以来自 entry point（静态）或 DB（`harness_agent_specs`），运行时合并两层：
静态优先，DB 只提供 active 版本；非法 DB 行会跳过并记日志，不会拖垮整个 catalog。

```bash
# 发布（immutable：同 agent_id+version 已存在返回 409）
curl -X POST http://localhost:8000/v1/admin/agents \
  -H "Content-Type: application/json" \
  -d '{"spec": {"agent_id":"ops-copilot","version":"2","system_prompt":"...","tools":["calculator"]}}'

# 管理视图（含 disabled）与停用/启用
curl http://localhost:8000/v1/admin/agents
curl -X POST http://localhost:8000/v1/admin/agents/ops-copilot/2/disable
curl -X POST http://localhost:8000/v1/admin/agents/ops-copilot/2/enable
```

- 有认证配置时管理接口要求平台级 `platform-admin` 角色（`HARNESS_PLATFORM_ADMIN_ROLE`）；
  租户级 DB API Key 的 `admin` 角色不能修改全局目录；legacy 部署级 `HARNESS_API_KEY` 的 admin 角色仍可用；
  开发模式（未配置认证）直接允许；
- 停用只影响新会话/发现；已创建会话继续使用固定快照；
- 灰度按租户做：先用 `set-agent-policy` 把非试点租户固定到旧版本，再给试点租户授权新版本。
  无租户策略行的租户会取最新 active 版本，因此发布前应先固定存量租户。

## 关键配置

| 变量 | 默认值 | 作用 |
| :--- | :--- | :--- |
| `HARNESS_ENV` | development | `production` 会强制认证与 PII 密钥并关闭 `/docs` |
| `HARNESS_MAX_STEPS` | 12 | 单 run 最大推理步数 |
| `HARNESS_MAX_TOTAL_TOKENS` | 32000 | 单 run token 上限 |
| `HARNESS_MAX_OUTPUT_TOKENS` | 4096 | 单次模型调用 max_tokens 上限 |
| `HARNESS_MAX_TOOL_CALLS_PER_STEP` | 32 | 单步最多接受的 tool_calls 数 |
| `HARNESS_WRAP_TOOL_OUTPUT` | true | 工具输出包裹 `<untrusted_data>` 并注入信任边界约定 |
| `HARNESS_RUN_TIMEOUT_SECONDS` | 180 | 单 run 墙钟上限 |
| `HARNESS_MAX_CONSECUTIVE_REPEATS` | 2 | 相同工具+参数连续次数阈值 |
| `HARNESS_SESSION_SINGLE_RUN` | true | 同一会话同时只允许一个活跃 run；并发创建返回 `409 SESSION_BUSY` |
| `HARNESS_STALE_RUN_SECONDS` | 900 | 无 lease 的 RUNNING run 超过该时间由维护任务判失败 |
| `HARNESS_IDEMPOTENCY_ORPHAN_SECONDS` | 60 | 幂等记录已抢占但 run 未创建的宽限期，超时可回收 |
| `HARNESS_WORKER_CONCURRENCY` | 4 | 每个进程并发消费的 run 数 |
| `HARNESS_WORKER_MAX_ATTEMPTS` | 5 | 单 run 最大抢占次数，超过标记 `MAX_ATTEMPTS` |
| `HARNESS_CONTEXT_MAX_TOKENS` | 16000 | 单次上下文预算 |
| `HARNESS_TOOL_OUTPUT_MAX_CHARS` | 4000 | 超长输出卸载阈值 |
| `HARNESS_ENABLE_PII_REDACTION` | true | 是否启用 PII 网关 |
| `HARNESS_ENABLE_SUMMARY_COMPACTION` | true | 是否启用滚动摘要 |
| `HARNESS_REQUIRE_APPROVAL_FOR_HIGH_RISK` | true | 高危工具强制 HITL |
| `HARNESS_AUTH_REQUIRED` | false | 强制鉴权（per-tenant DB Key 或 legacy 全局 Key）；`HARNESS_ENV=production` 时缺失认证配置会启动失败 |
| `HARNESS_PLATFORM_ADMIN_ROLE` | platform-admin | 全局 Agent 目录的平台管理角色；租户 admin Key 不继承 |
| `HARNESS_CORS_ORIGINS` | 空 | 逗号分隔的浏览器 Origin；空则关闭 CORS |
| `HARNESS_BIND_HOST` | 127.0.0.1 | Docker Compose 暴露 API 的宿主地址；对外部署需自行改 0.0.0.0/反代 |
| `HARNESS_MAX_REQUEST_BYTES` | 1000000 | HTTP 请求体上限（字节）；拒绝 chunked/无 Content-Length |
| `HARNESS_REQUIRE_AGENT_SPEC` | false | 新会话必须绑定 AgentSpec，禁止 legacy inline 会话绕过租户白名单 |
| `HARNESS_API_KEY` | 空 | 非空时启用 legacy 全局 API Key 鉴权，并要求租户头 |
| `HARNESS_JWT_ENABLED` | false | 启用用户级 JWT/OIDC 验签 |
| `HARNESS_SECRET_KEY` | 空 | PII vault 落盘加密密钥；`HARNESS_ENV=production` 时必须有 secret 或 KMS，否则启动失败 |
| `HARNESS_LOG_LEVEL` | INFO | `harness serve` 及容器启动时应用的应用日志级别 |

## HTTP & SSE

发现已注册 Agent（只读；不含 system_prompt/metadata）：

```bash
curl http://localhost:8000/v1/agents
curl http://localhost:8000/v1/agents/ops-copilot
curl "http://localhost:8000/v1/agents/ops-copilot?version=1"
```

管理接口（发布/停用/启用，需平台级 `platform-admin` 角色）：

```bash
curl -X POST http://localhost:8000/v1/admin/agents \
  -H "Content-Type: application/json" \
  -d '{"spec": {"agent_id":"ops-copilot","version":"2","system_prompt":"..."}}'
curl http://localhost:8000/v1/admin/agents
curl -X POST http://localhost:8000/v1/admin/agents/ops-copilot/2/disable
```

查看某个会话固定的 Agent 快照：

```bash
curl http://localhost:8000/v1/sessions/{session_id}/agent
```

创建会话（可选白名单与角色）：

```bash
curl -X POST http://localhost:8000/v1/sessions \
  -H "Content-Type: application/json" \
  -d '{
    "tenant_id":"acme",
    "user_id":"u_001",
    "allowed_tools":["calculator"],
    "user_roles":["ops"]
  }'
```

同步/流式执行：

```bash
curl -X POST http://localhost:8000/v1/runs \
  -H "Content-Type: application/json" \
  -d '{"session_id":"sess_xxx","input":"计算 (128 + 64) * 3.5"}'

curl -N -X POST http://localhost:8000/v1/runs/stream \
  -H "Content-Type: application/json" \
  -d '{"session_id":"sess_xxx","input":"查一下当前 UTC 时间"}'
```

审批：

```bash
# 待审批列表
curl http://localhost:8000/v1/approvals?run_id=run_xxx

# 审批界面看明文参数（不写回状态）
curl http://localhost:8000/v1/approvals/{approval_id}/preview

# 批准/驳回并恢复
curl -X POST http://localhost:8000/v1/runs/{run_id}/resume \
  -H "Content-Type: application/json" \
  -d '{"approved":true,"reviewer":"alice","comment":"LGTM"}'
```

其它：`GET /v1/runs/{run_id}/checkpoints`、`GET /v1/runs/{run_id}/traces`、`GET /v1/tools`。

异步 run 事件回放：

```bash
# 已持久化的生命周期/tool 事件（含 seq，不含 token.delta）
curl "http://localhost:8000/v1/runs/{run_id}/events?after_seq=0"

# SSE 跟随；终端后自动结束，空闲时发送 keep-alive 注释
curl -N "http://localhost:8000/v1/runs/{run_id}/events/stream?after_seq=0"
```

## 后台 Worker / 异步 Run

```bash
curl -X POST http://localhost:8000/v1/runs/async \
  -H "Content-Type: application/json" \
  -d '{"session_id":"sess_xxx","input":"长任务..."}'
# 202 {"status":"pending","run_id":"run_xxx"}
```

- `HARNESS_WORKER_ENABLED=true` 时 `harness serve` 会启动 worker；
- `HARNESS_WORKER_CONCURRENCY` 控制每个进程的并发消费数（默认 4）；同一会话仍受
  `HARNESS_SESSION_SINGLE_RUN` 串行保护；
- `HARNESS_WORKER_MAX_ATTEMPTS`（默认 5）防止 poison run 无限重试；
- worker 用 `FOR UPDATE SKIP LOCKED` + 租约抢占 `PENDING` 或租约过期的 `RUNNING` run；
- 每次 claim 轮换 `lease_token`（迁移 015）；heartbeat、renew、release 和 run 状态更新都校验
  token，租约被其他 worker 回收后旧 worker 写入返回 `CONCURRENCY_CONFLICT`；
- 执行完成后清理租约；worker 崩溃则租约到期后由其他副本回收；
- 消息持久化 `run_id`；重跑时以本 run 输入消息为界重建历史，包含输入前对话和本 run 已有消息，
  不吸收输入之后其他 run 的输出；
- 异步 run 通过 `GET /v1/runs/{run_id}` 轮询，不提供 SSE（同步/流式接口不受影响）；
- `HARNESS_WORKER_POLL_INTERVAL`（默认 0.5s）、`HARNESS_WORKER_LEASE_SECONDS`（默认 300s）。

终态事件与常规 Run 终态写入同一事务。完成事件的正文由授权后的读取接口从 Run 结果生成。
迁移 021 会清理旧事件中重复存放的正文和工具错误详情。

## API 幂等

`POST /v1/runs` 和 `POST /v1/runs/stream` 支持：

```text
Idempotency-Key: <client-generated-key>
```

- 作用域：`tenant + run.create + key`；
- 同 key、同 payload（session/input/model/temperature/metadata）→ 返回同一个 run；
- 已完成/失败/取消的 run，stream 请求会 replay `run.started` + 终态事件；
- 同 key、不同 payload → `409`；
- 同 key 仍执行中 → `409 IDEMPOTENCY_IN_PROGRESS`，客户端应稍后重试；
- 抢占后 run 未创建且超过 `HARNESS_IDEMPOTENCY_ORPHAN_SECONDS` → 自动回收并重新创建；
- key 长度上限 200。

已有幂等记录在 Run 配额检查前处理，普通请求限流仍在 HTTP 中间件生效。

## Run 取消与租户配额

```text
POST /v1/runs/{run_id}/cancel
```

- `RUNNING`：写入取消标志，执行进程在步/工具边界检查，未执行的工具调用会补占位消息保持配对；
- `WAITING_APPROVAL`/`PENDING`：直接取消，并把 pending approval 置为 `cancelled`；
- 终态再次取消 → `409`；
- SSE 事件流会收到 `run.cancelled`。

配额管理：

```bash
harness set-quota --tenant acme --max-concurrent-runs 4 \
  --max-requests-per-minute 60 --max-tokens-per-day 100000
harness show-quota --tenant acme
```

- `TENANT_RATE_LIMITED`（`429` + `Retry-After: 60`）：固定分钟窗口；
- `TENANT_CONCURRENCY_EXCEEDED`：活跃 run（running/waiting_approval/pending）超过上限；
- `TENANT_TOKEN_QUOTA_EXCEEDED`：当日已用 token 超过上限，下一次创建 run 时拦截；
- 每日用量在 run 进入终态时记账。

并发上限的权威判断在存储层：`create_run_with_input` 在同一事务里按租户串行化计数
（PostgreSQL 使用租户级 advisory lock），超限则整笔回滚，不留下 Run、输入消息或
Vault 写入。应用层的 `count_active_runs` 只用于尽早失败，不承担正确性。`/v1/runs`、
`/v1/runs/async` 和 `/v1/runs/stream` 走同一条准入边界：流式入口在发送响应头之前
完成创建，配额和会话串行（`409 SESSION_BUSY`）都以普通 HTTP 错误返回，不会出现
200 之后断流。被拒请求只清理自己持有的幂等预留，额度释放后可以用原 key 重试。

## 指标与可观测

```bash
curl http://localhost:8000/metrics
```

内置 Prometheus 指标：

| 指标 | 类型 | 说明 |
| :--- | :--- | :--- |
| `harness_http_requests_total` | counter | method/path/status |
| `harness_http_request_duration_seconds` | histogram | HTTP 延迟 |
| `harness_runs_total` | counter | tenant/status |
| `harness_run_duration_seconds` | histogram | run 墙钟耗时 |
| `harness_llm_tokens_total` | counter | tenant/kind(prompt/completion) |
| `harness_tool_calls_total` | counter | tenant/tool/status |
| `harness_tool_duration_seconds` | histogram | 工具耗时 |
| `harness_quota_rejections_total` | counter | reason(rate_limit/concurrency/tokens_per_day) |
| `harness_worker_claims_total` | counter | worker 抢占次数 |
| `harness_idempotency_replays_total` | counter | sync/stream replay |

`/metrics`、`/healthz`、`/readyz` 不要求 API Key；生产建议只在内网/监控网段暴露。
指标是进程内聚合，多副本时由 Prometheus 分别抓取后汇总。

## 可靠性 / 后台维护

- **Worker heartbeat**：长任务执行期间按租约的 1/3（或显式
  `HARNESS_WORKER_HEARTBEAT_INTERVAL_SECONDS`，且始终小于租约）续租；租约丢失会取消本地执行并
  交给新 owner，避免旧 worker 继续跑写。
- **MaintenanceService**：默认每 60s 执行一次：
  - 清理超过 `HARNESS_IDEMPOTENCY_TTL_SECONDS` 的幂等记录；
  - 清理超过 `HARNESS_RATE_LIMIT_WINDOW_RETENTION_SECONDS` 的限流窗口；
  - 将过期审批置为 `expired`、按 `HARNESS_APPROVAL_ESCALATION_SECONDS` 标记升级；
  - 将无 lease 且超过 `HARNESS_STALE_RUN_SECONDS` 未更新的 RUNNING run 置为
    `failed/RUN_ORPHANED`（进程崩溃/客户端断连的兜底）。
- **审批通知**：配置 `HARNESS_NOTIFICATION_WEBHOOK_URL` 后，
  `approval.required` / `approval.decided` 会 POST JSON 到外部 Webhook：
  ```json
  {"event":"approval.required","timestamp":"...","payload":{...}}
  ```
  Webhook 失败只记录日志，不阻塞审批或 run。

## OTel Tracing / Prometheus 告警栈

启用 OTel 导出：

```env
HARNESS_OTEL_ENABLED=true
HARNESS_OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
HARNESS_OTEL_SERVICE_NAME=agent-harness
HARNESS_OTEL_SAMPLE_RATIO=1.0
```

启动本地观测栈（Jaeger + Prometheus + Alertmanager + webhook sink）：

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml up --build -d
```

| 组件 | 地址 |
| :--- | :--- |
| Jaeger UI | http://localhost:16686 |
| Prometheus | http://localhost:9090（可用 `PROMETHEUS_PORT` 覆盖） |
| Alertmanager | http://localhost:9093 |
| Alert webhook sink | http://localhost:9099/alerts |
| Grafana | http://localhost:3000（`GRAFANA_PORT` / `GRAFANA_ADMIN_PASSWORD` 可覆盖） |

- OTel span 名称：`agent.run`、`llm.step.*`、`tool.*`、`METHOD /path`；
- 传入的 `traceparent` 会被提取，HTTP → run → LLM/tool → 出站 httpx 形成一条 trace；
- Grafana 自动 provisioning `deploy/grafana/dashboards/harness-overview.json`；
- Prometheus 抓取 `harness-api:8000/metrics`，规则见
  `deploy/prometheus/alert-rules.yml`：
  run 失败率、run P95 延迟、HTTP 5xx、配额拒绝突增；
- Alertmanager 默认把告警 POST 到 `alert-sink`；生产把
  `deploy/alertmanager/alertmanager.yml` 的 webhook URL 换成飞书/钉钉/Slack/PagerDuty；
- `deploy/alert-sink.py` 只是本地演示接收器，会打印告警 JSON。

## 数据生命周期

消息分页（游标为 `seq_no`，返回按时间升序）：

```bash
curl "http://localhost:8000/v1/sessions/sess_xxx/messages?limit=50"
curl "http://localhost:8000/v1/sessions/sess_xxx/messages?limit=50&before_seq=100"
```

- `has_more=true` 时用 `next_before_seq` 继续向更早翻页；
- 会话详情接口仍返回全部消息，聊天 UI 建议走分页接口；
- `DELETE /v1/sessions/{session_id}` 硬删除会话，级联清理 runs/messages/checkpoints/approvals/traces/artifacts/invocations。

保留期清理：

```bash
# 先 dry-run
harness purge --older-than-days 30 --dry-run
# 真正删除（跳过仍有 active run 的会话；带 --tenant 时幂等/限流记录也只清理该租户）
harness purge --older-than-days 30 --tenant acme
```

## 密钥轮换与 KMS

vault 密文格式：

```json
{"__vault_enc__": "...", "__key_id__": "v1"}
```

- `HARNESS_SECRET_KEY` + `HARNESS_VAULT_KEY_ID` 是 active key；
- `HARNESS_VAULT_PREVIOUS_KEYS`（JSON）保留旧 key 用于读取：
  ```env
  HARNESS_SECRET_KEY=<new>
  HARNESS_VAULT_KEY_ID=v2
  HARNESS_VAULT_PREVIOUS_KEYS={"v1":"<old>"}
  ```
- 轮换存量：

```bash
HARNESS_OLD_SECRET_KEY=<old> HARNESS_NEW_SECRET_KEY=<new> \
  harness rotate-vault-key --old-key-id v1 --new-key-id v2 --dry-run
# 确认后去掉 --dry-run
```

重加密使用条件更新（`WHERE pii_vault = 旧密文`），避免覆盖并发写入；重复执行会跳过已轮换行。
全部完成后再从 `HARNESS_VAULT_PREVIOUS_KEYS` 移除旧 key。

### KMS

配置 `HARNESS_KMS_URL` + `HARNESS_KMS_TOKEN` 后，底座通过通用 HTTP 契约取 key：

```http
GET {HARNESS_KMS_URL}/keys/{key_id}
Authorization: Bearer {HARNESS_KMS_TOKEN}

{"secret": "<key-material>"}
```

不绑定具体云厂商；AWS KMS/阿里云 KMS 可用一层 adapter/gateway 转成该契约。
结果按 key_id 缓存在进程内。

## 审批流

高危工具触发 HITL 后，审批记录包含：

- `requester_id`：展示用发起人标签（session user）；
- `requester_subject`：服务端认证主体（`user:<sub>` / `key:<key_id>` / `legacy`），四眼校验用它；
- `reviewer`：实际审批人标签（JWT 模式下来自 token，不信任 body）；
- `expires_at`：超过 `HARNESS_APPROVAL_TIMEOUT_SECONDS`（默认 3600s）后过期；
- `escalated_at`：超过 `HARNESS_APPROVAL_ESCALATION_SECONDS` 后标记升级（默认关闭）。

行为：

- 申请人审批自己的请求 → `403 APPROVAL_SELF_REVIEW`（按认证主体比较；API Key 场景同一
  Key 即使伪造 `requester_id`/`reviewer` 标签也不能自批，只有平台管理员可覆盖）；
- 审批过期后 decide/resume → `410 APPROVAL_EXPIRED`；
- `approver`（`HARNESS_APPROVAL_APPROVER_ROLE`）和 `admin` 可跨用户读取/处理审批；
- 审批列表在读取时按当前租户惰性过期/升级（有 `limit`），维护任务全局周期处理；
  外部邮件/IM 通知尚未接入。

审批接口可传 `resume_async: true`，在同一事务记录审批决定并让 Worker 恢复原 Run。
部署需要有 Worker 消费。审批等待期间暂停运行时限，恢复时沿用剩余预算。

## 认证与租户隔离

推荐启用 **按租户签发的 DB API Key**：

```env
HARNESS_AUTH_REQUIRED=true
```

创建密钥（明文只显示一次，数据库只存 SHA-256）：

```bash
harness create-api-key --tenant acme --name ci --roles ops,admin
harness list-api-keys --tenant acme
harness revoke-api-key key_xxx
```

请求只带一个头即可，租户由密钥决定：

```text
X-API-Key: hk_acme_xxx
```

- 缺少/错误/已撤销/已过期 Key → `401`；
- DB Key 的角色绑定在密钥上，忽略可伪造的 `X-User-Roles`；
- 可选的 `X-Tenant-Id` 必须与 Key 的租户一致，否则 `403 TENANT_MISMATCH`；
- 跨租户访问 session/run/approval（包括 preview/decide）→ `404`，不泄露资源是否存在；
- `/healthz`、`/readyz` 保持公开。

兼容旧模式：`HARNESS_API_KEY` 非空时仍接受 **全局 Key + `X-Tenant-Id`**，
此时租户/角色头由调用方声明，适合内网单租户；新部署建议用 DB Key。

### 用户级 JWT/OIDC

```env
HARNESS_JWT_ENABLED=true
HARNESS_JWT_SECRET=<hs256-secret>        # HS256
# 或：
HARNESS_JWT_JWKS_URL=https://idp/.well-known/jwks.json
HARNESS_JWT_ALGORITHM=RS256
HARNESS_JWT_ISSUER=https://idp/
HARNESS_JWT_AUDIENCE=agent-harness
```

请求：

```text
Authorization: Bearer <jwt>
```

- 身份来自 claims：`sub` → user，`tenant_id` → tenant，`roles` → roles（名称可通过
  `HARNESS_JWT_TENANT_CLAIM` / `HARNESS_JWT_USER_CLAIM` / `HARNESS_JWT_ROLES_CLAIM` 覆盖）；
- `exp` 必填；issuer/audience 可配；支持 PyJWT 的 HS*/RS*/ES*（OIDC JWKS 需 `HARNESS_JWT_JWKS_URL`）；
- JWT 用户的会话/run/approval 默认只能访问自己的；`HARNESS_JWT_ADMIN_ROLE`（默认 `admin`）
  可跨用户；`GET /v1/sessions` 自动按用户过滤；
- `GET /v1/auth/me` 返回当前 tenant/user/roles/auth_type；
- JWT 优先于 API Key；DB Key / legacy 仍可用。

> DB Key 解决“全局 Key + 自声明租户”的越权问题，但仍是租户级 API Key；需要用户级隔离时用 JWT。
> 本项目只负责验签，不签发/刷新 token，token 生命周期由 IdP 管理。

## 工具写法

```python
from pydantic import BaseModel, Field
from agent_harness import RiskLevel, ToolContext, tool


class RefundArgs(BaseModel):
    phone: str = Field(..., pattern=r"^1[3-9]\d{9}$")
    amount: float = Field(..., gt=0)


@tool(
    name="refund",
    args_schema=RefundArgs,
    risk_level=RiskLevel.HIGH,
    requires_approval=True,
)
async def refund(args: RefundArgs, ctx: ToolContext) -> str:
    # ctx.tenant_id / ctx.user_id / ctx.session_id 可用于业务侧数据隔离
    # ctx.idempotency_key 形如 'run_xxx:call_yyy'，可用于业务侧幂等
    return f"已为 {args.phone} 退款 {args.amount}"
```

普通函数仍可用类型注解自动生成 schema：

```python
@tool(name="utc_clock")
def utc_clock() -> dict[str, str]:
    ...
```

需要重试的工具必须显式声明幂等：

```python
@tool(name="sync_order", max_retries=2, idempotent=True)
async def sync_order(order_id: str) -> dict[str, str]:
    ...
```

## 租户隔离与 RLS

两层防护：

1. **存储查询**：session/run/messages/approvals/checkpoints/traces/artifacts 等读取支持
   `tenant_id=` 条件；API 对请求租户传入该条件，跨租户直接返回 404。
2. **PostgreSQL RLS**：`014_rls_tenant_isolation.sql` 对 13 张表启用 Row-Level Security，
   `017_tenant_agent_allowlist.sql` 为 `harness_tenant_agents`、`019_run_events.sql` 为
   `harness_run_events` 追加策略，共 15 张表；
   策略读取 `current_setting('app.tenant_id', true)`。
   - 迁移不 `FORCE` RLS，表 owner 仍可跑迁移/维护；
   - 生产 API 使用非 owner 角色，连接池获取连接时自动执行
     `set_config('app.tenant_id', <tenant>, false)`，释放前清空；
   - 创建受限角色：
     ```bash
     harness rls-setup --role harness_app --password '...'
     HARNESS_POSTGRES_APP_DSN=postgresql://harness_app:...@host/db harness serve
     ```
   - 新增表（017 `harness_tenant_agents`、019 `harness_run_events`）后需重跑 `rls-setup`，
     或手工给 app 角色补授权；`harness_schema_migrations` 保持 owner-only。
   - 不配置 `HARNESS_POSTGRES_APP_DSN` 时使用 owner 连接池（开发模式，RLS 被绕过）；
   - worker 用 owner/bypass 连接池跨租户 claim，执行 run 时切换 tenant context；
   - API 租户上下文来自认证主体；`HARNESS_ENV=production` 且没有任何认证配置会直接启动失败。

## KMS

- `HARNESS_KMS_PROVIDER=http`：通用 HTTP 契约 `GET /keys/{key_id}`；
- `HARNESS_KMS_PROVIDER=aws`：AWS KMS envelope encryption（安装 `agent-harness[aws]`）：
  - 每次写入调用 `GenerateDataKey` 生成数据密钥；
  - vault 用数据密钥加密，KMS 包裹的数据密钥随密文保存；
  - 读取时 `Decrypt` 解包数据密钥，再解 vault；
  - 需要 `pip install boto3`，配置 `HARNESS_KMS_AWS_KEY_ID` / `HARNESS_KMS_AWS_REGION`；
- 旧的 secret/Fernet 密文保持兼容，按 `__vault_enc__`/`__key_id__` 读取。

## Python SDK / 插件 / 负载测试

### Python SDK

```python
from agent_harness.sdk import HarnessClient

with HarnessClient("http://127.0.0.1:8000", api_key="hk_...") as client:
    session = client.create_session(title="demo", allowed_tools=["calculator"])
    run = client.create_run(session["session_id"], "Calculate 2+2")
    print(run["final_output"])

    for event in client.stream_run(session["session_id"], "What time is it?"):
        print(event["event"], event["data"])
```

SDK 支持：session/run/SSE/approval、异步 run、幂等键、API Key/JWT 请求头、错误类型。
示例在 `examples/sdk/quickstart.py`。

### 工具插件

插件通过 Python entry point 注册 `ToolSpec`：

```toml
[project.entry-points."agent_harness.tools"]
my_tools = "my_package.tools:get_tools"
```

```bash
HARNESS_PLUGINS_ENABLED=true harness serve
```

插件不会绕过白名单、RBAC、风险等级和 HITL。示例在 `examples/plugins/`。

### Docker 工具沙箱

可信部署包可注册 `ToolSpec(sandbox_image="your-tool@sha256:…", ...)`，并设置
`HARNESS_DOCKER_TOOL_SANDBOX_ENABLED=true`。沙箱工具通过 stdin/stdout 传递 JSON，复用底座
的权限、参数校验、审批和超时。例子和可重复验收命令见 [只读订单 Agent](examples/order_pilot/)。

- Docker CLI 及其可信 daemon 需要由部署方提供。生产应预先安装并固定工具镜像摘要。
  执行时仅使用已安装的镜像，按检查后的本地镜像 ID 启动。带有 `VOLUME` 声明的镜像拒绝执行。
- 容器默认断网、非 root、只读根文件系统，无宿主挂载。工具有独立 `/tmp`，固定限制 CPU、
  内存、进程数及输入输出大小。Docker 本身的内建安全机制仍需由部署方保持启用。
- 容器只收到本次工具参数以及租户、用户、角色、会话、Run 和幂等标识。已授权工具参数可能含
  还原后的业务值。Vault、模型和数据库凭据、宿主环境均不随请求传入。
- 启用后仍应只注册部署方批准的镜像。常规 Python 插件的注册代码有 Harness 进程的权限，
  沙箱只隔离镜像内 handler。Docker daemon 是特权边界，使用专用运行节点或受控 daemon。
  公网多租户的任意代码执行还需要更强的隔离与独立审计。
- 整个调用结束或取消后会尝试清理容器。遇到宿主异常退出或 daemon 故障，部署侧应检查
  标签 `agent-harness.tool-sandbox=true` 的残留容器。

### 负载/混沌

```bash
# 对运行中的服务做一次 HTTP 并发冒烟
python scripts/load_test.py --base-url http://127.0.0.1:8000 \
  --concurrency 10 --requests 50
```

自动化回归包含：并发 run、worker 租约独占/过期回收/旧 worker fencing、provider 故障失败状态、
run 级消息上下文、AgentSpec 契约/发现/CLI、DB Agent 目录/管理 API、租户白名单、快照审计、
迁移跟踪/校验、单活跃 run、审批 IDOR、跨 run tool id、工具输出信任边界、角色撤销等。

## 测试

```bash
uv run pytest -q
uv run ruff check src tests
```

真实 PostgreSQL 集成测试默认尝试 `localhost:5433`，可用 `HARNESS_TEST_PG_DSN` 覆盖；
数据库不可用时自动 skip。CI 使用 PostgreSQL 16 service，并额外执行
`uv run python scripts/check_migrations.py`（同一 schema 连跑两次迁移）和 Docker build。

## 数据表

`harness_sessions`、`harness_runs`、`harness_messages`、`harness_checkpoints`、
`harness_approvals`、`harness_trace_spans`、`harness_artifacts`、`harness_tool_invocations`、`harness_api_keys`、
`harness_schema_migrations`（migrate 管理）、`harness_run_events`、
`harness_tenant_quotas`、`harness_tenant_usage`、`harness_tenant_agents`、`harness_agent_specs`、
`harness_rate_limit_windows`、`harness_idempotency_keys`。

## 已知边界

- `HARNESS_SECRET_KEY` 为空时 `pii_vault` 仍以明文落库；生产必须设置高熵密钥
  （例如 `openssl rand -hex 32`），并妥善轮换。
- API 层支持 per-tenant DB API Key（推荐）和 legacy 全局 Key；DB Key 的租户/角色由密钥绑定。
  legacy 模式的租户/角色头仍由调用方声明。存储层查询仍按 ID，需要调用方始终走 API 层。
- AgentSpec 目录 = 静态 entry point + DB `harness_agent_specs`；静态层优先，DB 只加载 active。
  DB 行非法会跳过并记日志；DB 不可用时回退静态层。新增/升级静态业务包需要重启进程。
  `agent_version` 省略时按注册顺序取最后版本，不做 semver。
- DB 目录是全局平台目录，不是租户私有；没有按比例灰度或 default-version 机制，
  灰度依靠 `harness_tenant_agents` 的 per-tenant 版本固定。发布新版本前应先固定存量租户，
  否则无策略租户会直接取最新 active 版本。
- 停用版本只影响发现和新会话；已创建会话继续按固定快照运行。停用/删除被租户 pin 的版本后，
  该租户新会话会得到 404，需要先调整 allowlist。
- `harness_agent_specs` 没有 RLS（平台目录），通过 admin API/CLI 控制写入；app 角色只需要
  SELECT，迁移后同样需要重跑 `rls-setup` 或补授权。`created_by` 仅记录发布者，没有完整变更历史。
- 管理接口在未配置认证时开放（开发模式）；生产配置缺少认证会启动失败，生产应开启
  `HARNESS_AUTH_REQUIRED` 并给平台管理账号 `platform-admin` 角色。租户级 Key 的 `admin`
  只代表租户管理员，不允许写全局 `harness_agent_specs`。
- 静态 entry point spec 不能通过管理 API 停用，只能改代码/移除 entry point；DB 目录存完整
  spec（含 prompt），依赖数据库访问控制保护。
- 租户 allowlist 无策略行时 allow-all；首次设置后进入 allowlist 模式，未列出的 Agent 不可见。
  owner/CLI 写入绕过 RLS，app 角色读取受策略约束。
- allowlist 只约束 AgentSpec 绑定；legacy inline 会话（不带 `agent_id`）默认仍可用。
  需要完全禁用 inline 会话时，设置 `HARNESS_REQUIRE_AGENT_SPEC=true`，或在网关/认证层另加控制。
- Session 快照存 JSONB（含 prompt/tools/model/limits）；`GET /v1/sessions/{id}` 只返回
  `agent_id`/`agent_version`/`agent_spec_hash`，完整快照通过
  `GET /v1/sessions/{id}/agent` 查看（受会话权限保护）。`AgentSpec.metadata` 未加密，不要放密钥。
- 绑定 AgentSpec 的会话拒绝 run 级 `model`/`temperature` 覆盖；要调整请发布新 spec 版本。
- `AgentSpec.required_roles` 的可信度取决于认证：开发/legacy 模式下角色由调用方自报，
  生产环境应开启 `HARNESS_AUTH_REQUIRED=true`。
- 高危工具的保证是 **at-most-once**：`started` 状态不会重放，宁可返回“结果未知”也不重复执行。
  需要精确恢复结果时，业务工具应使用 `ctx.idempotency_key` 做幂等/对账。
- 审批记录区分申请人/审批人并按服务端认证主体禁止自审；工具执行角色取 run 创建时
  （session 角色 ∩ 调用方当前角色）的快照，不以审批人角色提权；审批同时绑定
  `tool_call_id + tool_name + arguments fingerprint`，同名 id 换参数会重新审批。
- token 估算为启发式；provider 返回 usage 时以 usage 为准，缺失时用上下文/输出启发式兜底。
- API 响应默认 `Cache-Control: no-store`；请求体必须带 `Content-Length`，chunked 请求返回 411；
  超过 `HARNESS_MAX_REQUEST_BYTES` 返回 413。生产默认关闭 `/docs`/`/openapi.json`。
- Run 取消是协作式的：无法中断一个正在进行的 provider/tool 调用，只能在其返回后停止下一步；
  后台 worker 已独立，但一次 run 仍由单个 worker 进程执行。
- 同一会话默认串行执行（`HARNESS_SESSION_SINGLE_RUN=true`）：并发创建第二个活跃 run 返回
  `409 SESSION_BUSY`；这是为了避免并发 run 覆盖会话级 PII vault 与摘要。
- 并发配额在创建 run 的同一事务内判定，同一租户的并发提交最多一条越过上限；应用层
  预检查只减少无谓工作，不承担正确性。
- 异步 run 持久化生命周期/tool 事件（`harness_run_events`），可通过
  `GET /v1/runs/{id}/events` 或 `/events/stream` replay；**token.delta 不落库**，不是逐 token
  流，客户端仍可轮询 run 状态。worker 丢失租约会取消本地执行协程，但已经发出的 provider/tool
  外部调用可能无法强制中止，工具副作用仍需业务侧用 `ctx.idempotency_key` 做幂等。
- 租约 fencing 只保护 run 状态写入；失租 worker 仍可能完成一次在途调用并追加消息。
- 会话删除是硬删除，没有回收站/恢复；仍有 active run 的会话删除返回 `409 SESSION_BUSY`，
  保留期清理同样跳过这些会话。
- 指标为进程内聚合，进程重启会清零；多副本需要 Prometheus 侧聚合。`/metrics` 不要求
  API Key（tenant/tool 标签已做未知工具收敛），生产应只在内网/反代暴露；`/docs` 在 production 关闭。
- Webhook 通知是 best-effort，没有持久化 outbox/重试；维护任务是进程内周期执行，多副本会重复执行。
- Python SDK 目前是同步客户端；插件通过 entry point 加载，插件本身需要安装在运行环境里。
- RLS 策略需要非 owner 数据库角色才生效；当前开发默认 owner 会绕过策略。
- AWS KMS adapter 需要安装 `agent-harness[aws]`（boto3）；HTTP KMS 契约仍是默认路径，真实 AWS 尚未验收。
- vault 轮换 CLI 目前只支持本地 secret/Fernet keyring；AWS KMS envelope 密文的轮换需要按
  KMS key 版本流程单独处理（见 `VaultCipher`）。
- JWT 用户隔离只对 `auth_type=jwt` 生效；DB API Key 仍是租户级访问。JWKS 缓存由 PyJWT 管理。
- 审批过期/升级由维护任务处理，也可在读取时惰性兜底；外部通知（邮件/IM）尚未接入。
- vault 轮换是批量重加密，不是在线双写；轮换期间若有 run 用旧 key 写回，需要再跑一次或短暂停写。
- KMS 适配器使用同步 HTTP + 进程内缓存，不包含云厂商 SDK、密钥版本发现或自动重试。
- 本次只验证了观测栈 compose 配置，未在本机实际拉取/运行 Jaeger/Prometheus/Alertmanager 容器。
