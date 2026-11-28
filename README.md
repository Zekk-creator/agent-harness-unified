# Agent Harness — 应用级 AI Agent 运行底座

基于 **Python 3.11 + FastAPI + OpenAI 兼容协议 + PostgreSQL (`asyncpg`)** 构建的应用级 AI Agent 运行时底座，面向生产环境提供完整的执行闭环、状态持久化、人机协同审批（HITL）、安全护栏与全链路可观测性。

## 架构总览

```text
agent_harness/
├── migrations/
│   └── 001_init.sql                # PostgreSQL 生产表结构（sessions/runs/messages/checkpoints/approvals/trace_spans）
├── src/agent_harness/
│   ├── config.py                   # 环境变量与 .env 类型化配置加载
│   ├── core/
│   │   ├── types.py                # 领域模型（Session, RunState, Message, Checkpoint, Approval, TraceSpan, StreamEvent）
│   │   ├── errors.py               # 结构化异常体系（预算超限、护栏拦截、乐观锁冲突、上游重试等）
│   │   ├── context.py              # 上下文工程（Token 预算、工具调用配对安全压缩、大输出头尾截断）
│   │   ├── middleware.py           # 中间件管道（PII/密钥脱敏、策略护栏、结构化审计日志）
│   │   ├── tracing.py              # 全链路 Trace/Span 采集并持久化至 PostgreSQL
│   │   └── engine.py               # 核心 AgentRuntime（ReAct 循环、预算熔断、Checkpoint 断点续跑、HITL 暂停与恢复、SSE 流式输出）
│   ├── providers/
│   │   ├── base.py                 # ModelProvider 抽象协议
│   │   ├── openai_compat.py        # OpenAI 兼容 HTTP/SSE 客户端（支持 429/5xx 指数退避重试与流式 tool_calls 拼装）
│   │   └── mock.py                 # 确定性脚本化 MockProvider（用于离线回归与单元测试）
│   ├── tools/
│   │   ├── base.py                 # @tool 装饰器与自动 OpenAI JSON Schema 生成
│   │   ├── registry.py             # ToolRegistry & ToolExecutor（参数校验、超时控制、重试退避、高危审批判定）
│   │   └── builtins.py             # 内置安全工具与高危审批演示工具
│   ├── storage/
│   │   ├── base.py                 # StorageBackend 抽象契约
│   │   ├── postgres.py             # PostgreSQL asyncpg 连接池 + JSONB + 乐观锁并发控制实现
│   │   └── memory.py               # 异步安全内存后端（本地开发与单元测试）
│   ├── server/
│   │   ├── app.py                  # FastAPI REST + SSE 服务（/v1/sessions, /v1/runs, /v1/approvals, /v1/traces 等）
│   │   ├── deps.py                 # 依赖注入容器与生命周期管理
│   │   └── schemas.py              # 请求校验模型
│   └── cli.py                      # 运维 CLI（serve / migrate / run / doctor）
├── tests/                          # 完整自动化测试套件
├── docker-compose.yml              # PostgreSQL 16 + Harness API 一键启动编排
└── Dockerfile                      # 生产容器镜像
```

## 快速启动

### 方式一：Docker Compose（推荐，含 PostgreSQL 16）

```bash
cp .env.example .env
# 在 .env 中填入你的 HARNESS_OPENAI_BASE_URL、HARNESS_OPENAI_API_KEY、HARNESS_OPENAI_MODEL
docker compose up --build -d
```

服务启动后访问：
- 健康检查：`GET http://localhost:8000/healthz`
- 就绪探针（验证 PostgreSQL 连通性）：`GET http://localhost:8000/readyz`
- OpenAPI 文档：`http://localhost:8000/docs`

### 方式二：本地 Python 环境运行

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

cp .env.example .env
# 1. 初始化 PostgreSQL 表结构
harness migrate --migrations-dir migrations

# 2. 启动 HTTP/SSE 服务
harness serve --host 0.0.0.0 --port 8000
```

如需在不启动数据库、不消耗 Token 的情况下快速体验，可直接切换为内存存储与 Mock 模型：

```bash
HARNESS_STORAGE_BACKEND=memory HARNESS_PROVIDER=mock harness serve
```

## 对接不同 OpenAI 兼容模型服务

只需修改 `.env` 中的三个参数即可无缝切换：

| 平台 / 服务 | `HARNESS_OPENAI_BASE_URL` | `HARNESS_OPENAI_MODEL` 示例 |
| :--- | :--- | :--- |
| OpenAI | `https://api.openai.com/v1` | `gpt-4o-mini` / `gpt-4.1` |
| DeepSeek | `https://api.deepseek.com/v1` | `deepseek-chat` |
| 通义千问 (DashScope) | `https://dashscope.aliyuncs.com/compatible-mode/v1` | `qwen-plus` |
| 本地 vLLM / Ollama | `http://localhost:11434/v1` | `qwen2.5:14b` |

## 核心 HTTP & SSE 接口

1. **创建会话**
   ```bash
   curl -X POST http://localhost:8000/v1/sessions \
     -H "Content-Type: application/json" \
     -d '{"tenant_id":"acme","user_id":"u_001","title":"Ops Assistant"}'
   ```
2. **同步执行一次 Run**
   ```bash
   curl -X POST http://localhost:8000/v1/runs \
     -H "Content-Type: application/json" \
     -d '{"session_id":"sess_xxx","input":"计算 (128 + 64) * 3.5"}'
   ```
3. **流式执行（SSE）**
   ```bash
   curl -N -X POST http://localhost:8000/v1/runs/stream \
     -H "Content-Type: application/json" \
     -d '{"session_id":"sess_xxx","input":"查一下当前 UTC 时间"}'
   ```
4. **高危工具人机审批（HITL）与断点恢复**
   - 当模型调用 `requires_approval=True` 或 `risk_level=HIGH/CRITICAL` 的工具时，Run 自动进入 `waiting_approval` 状态并持久化 Checkpoint 与 Approval 记录。
   - 审批并恢复执行：
     ```bash
     curl -X POST http://localhost:8000/v1/runs/{run_id}/resume \
       -H "Content-Type: application/json" \
       -d '{"approved":true,"reviewer":"alice","comment":"Verified change ticket"}'
     ```
5. **可观测性查询**
   - 查询全链路 Span：`GET /v1/runs/{run_id}/traces`
   - 查询分步 Checkpoint：`GET /v1/runs/{run_id}/checkpoints`

## 运行自动化测试

```bash
# 使用 pytest
pytest -v

# 或零额外依赖使用标准库 unittest
PYTHONPATH=src python3 -m unittest discover -s tests -v
```
