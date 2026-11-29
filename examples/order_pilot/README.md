# 只读订单 Agent 验收

在仓库根目录运行。需要 Python 3.11+、uv 和可用的 Docker Linux daemon。

```bash
uv run --locked --with ./examples/order_pilot python examples/order_pilot/verify.py
```

命令会构建本地工具镜像，启动并清理一次性的 PostgreSQL 16，并通过 Harness 的 HTTP API 验证异步任务、同键重放与 JSON/SSE 回放。工具镜像只读取合成数据。验收会检查运行中的容器配置及超时后的清理结果。

也可以用配置好的真实模型复测。

```bash
uv run --locked --with ./examples/order_pilot python examples/order_pilot/verify.py --real-model
```

真实模型选项读取仓库 `.env` 或现有环境中的 OpenAI 兼容配置。只发送合成单号、提示词和合成工具结果。模拟模型另外覆盖猜测订单号、跳过查询和输出非法 JSON 的失败用例。

## 接入边界

- 业务入口只在请求含有一个有效订单号时创建会话和 Run。缺单号或存在多个单号时，在业务入口要求补充。模型先执行一次查询，再生成答复。`OrderPolicy` 会拒绝跳过查询、重复查询和使用与当次输入不符的单号。
- `AgentSpec` 和结构化工具声明由可信 Python 包通过 entry point 注册。实际查询逻辑在容器镜像内，按签名 JWT 对应的租户和用户查单。跨租户或同租户其他用户的订单统一返回查无记录。
- 工具从 stdin 读取 `{"arguments": {...}, "context": {...}}`，向 stdout 写单个 `{"result": ...}`。镜像只需要 Python 标准库。将 stdout 留给协议结果。
