# FluxGate M7 验收记录

2026-12-29 在基线 `f016ca2` 上验证。环境为 Windows amd64、Go 1.27.5、CGO、GCC、protoc 37.1 和 PostgreSQL 16.16。全量竞态回归通过，22 个受检包覆盖率均达到 85%。连接真实 PostgreSQL 的专项回归中，17 个 M7 顶层测试全部通过。

## 本地体验

在 `<repo-root>` 打开 PowerShell。用仅供本次演示的随机令牌启动，复制令牌后访问 [本机控制台](http://127.0.0.1:8080/admin/)。

```powershell
$demoToken = [guid]::NewGuid().ToString('N')
$demoToken
go run ./cmd/allinone -admin-token $demoToken -mock-addr 127.0.0.1:0
```

`-admin-token` 同时启用控制台与业务 API 鉴权。内存账本预置 `demo` 租户、10 USD 可用余额和当前模拟上游，重启后数据丢失。打开密钥管理，为 `demo` 创建业务密钥。明文只在创建成功时展示一次。用该密钥访问 `/v1/models` 和 `/v1/chat/completions`，在用量统计查看结果。管理令牌只用于 `/admin/v1/`。省略该参数并使用默认配置时，原有免鉴权演示保持不变。

浏览器实测覆盖登录、创建和吊销密钥、充值、修改模型列表、查看统计和退出。一次 1 USD 充值使初始可用余额从 10 USD 变为 11 USD。两次相同的零温度聊天请求依次为 MISS 和 HIT，页面显示成功率 100%、命中率 50%、8 Token 和 5 微美元，SVG 提示与接口一致。退出后当前标签页的令牌已清除。HTML、CSS、JavaScript 与 SVG 均由 Go 二进制提供，无前端构建步骤或外部资源请求。

## 部署与安全边界

生产配置默认关闭管理入口。推荐在内网独立监听，前置 TLS，使用高熵令牌，并为私有 Control gRPC 配置 `control.auth_token` 与 TLS。命令行参数可能出现在进程列表，长期凭据应通过环境变量或密钥管理服务注入。在现有 YAML 中合并这些字段，保留其余配置。

```yaml
admin:
  enabled: true
  token: "${FLUXGATE_ADMIN_TOKEN}"
  listen_addr: "127.0.0.1:8081"
control:
  sync_interval: 5s
```

- `admin.token` 至少 16 个可打印非空格 ASCII 字符。`Config.Redacted()` 掩码令牌。独立地址不得与网关或指标监听冲突。留空时控制台与网关共享监听器。
- `/admin` 重定向至 `/admin/`。所有管理 API 以 Bearer 令牌鉴权，固定长度摘要恒定时间比较。无效请求获得 401 和 `WWW-Authenticate: Bearer`。管理页面和 API 统一设置 `nosniff`、`DENY`、`no-store`、`no-referrer` 与同源 CSP。
- 控制台仅用 `sessionStorage` 保存管理令牌。业务密钥由 24 个随机字节编码，前缀为 `fg_`。账本只保留 SHA-256 摘要和脱敏前缀。上游凭据引用仅在私有控制链路传递，REST 输出采用字段白名单，不返回密钥或自定义请求头值。
- 首次编辑将初始 YAML 上游与本次变更一起提交，保留 API Key 和请求头中的环境变量引用。每个网关和 Worker 需提供对应变量。字面凭据会写入数据库，建议使用 `${ENV_VAR}`。上游表为空时继续使用静态路由。
- 本机管理写入成功后，返回前刷新快照或失效对应鉴权缓存。其他副本按 `control.sync_interval` 轮询版本，默认 5 秒。`0s` 停止后台同步，负数配置无效。Control 不可用或配置无效时保留原快照，后续轮询重试。
- 路由快照用 `atomic.Pointer` 发布，每次聊天固定使用同一快照及缓存版本。写入串行化，读取不获取更新锁。调度和健康统计保留自身同步。相同名称与地址复用熔断器和 EWMA 样本，替换客户端仅关闭空闲连接。Prometheus 单个采集器按当前拓扑暴露熔断状态。

## API 与统计口径

所有路径以 `/admin/v1` 开头。创建密钥成功返回 201，其余正常操作返回 200。参数错误、未认证、记录缺失、幂等冲突和控制面不可用分别返回 400、401、404、409、503。

| 方法与路径 | 行为 |
| --- | --- |
| `GET /upstreams` | 返回生效版本、模型映射、权重、优先级、启用状态、限额、熔断和 EWMA。版本 0 表示初始 YAML |
| `PUT /upstreams/{name}` | 提交完整上游配置，超时单位为毫秒。`keep_existing_api_key=true` 保留已有凭据，省略 `extra_headers` 保留已有请求头 |
| `DELETE /upstreams/{name}`、`POST /upstreams/reload` | 删除或同步重载。禁止删除或停用最后一个启用上游 |
| `GET /keys`、`POST /keys`、`PATCH /keys/{key_id}` | 按 `tenant_id` 查询、创建、更新名称与限额、吊销或恢复。空 `allowed_models` 允许全部模型，新建密钥不会重置已有租户余额 |
| `GET /tenants` | 可用余额、预扣、累计结算、用量事件数和活跃密钥数 |
| `POST /tenants/{tenant_id}/topup` | 提交 `topup_id`、正整数 `amount_micros` 和可选 `note`。重试沿用同一编号，租户或金额不同则返回 409 |
| `GET /tenants/{tenant_id}/topups` | 按时间倒序读取流水。`limit` 默认 100，上限 1000 |
| `GET /usage/stats` | 可选 `tenant_id`、`model`，按 `window=1h/24h/7d/all` 或 `from_ms`、`to_ms` 筛选 |

用量取已写入账本的事件，异步刷新前可能有延迟。时间区间为左闭右开，0 表示对应边界无限制。按 Unix 毫秒对齐到整点，只返回有记录的小时。状态码 200 至 399 算成功，缓存状态严格等于 `HIT` 算命中。平均时延按请求数计算，包含零值。Token 使用事件中记录的逻辑用量，缓存命中保留响应 Token，费用按实际结算统计。1 USD 等于 1,000,000 微美元。

## 门禁及复现

在仓库外准备独立的 `<work-dir>`，测试后清理。以下命令从 `<repo-root>` 执行。数据库集成测试使用专用 PostgreSQL 16，账户需具备创建和删除隔离 schema 的权限。测试优先读取 `FLUXGATE_TEST_PG_DSN`，其次读取 `FLUXGATE_PG_DSN`，均为空时跳过。

```powershell
$work = '<work-dir>'
$env:GOTMPDIR = Join-Path $work 'tmp'
$env:GOCACHE = Join-Path $work 'cache'
New-Item -ItemType Directory -Force -Path $env:GOTMPDIR,$env:GOCACHE
gofmt -l .
go vet ./...
go build ./...
go test -tags=live -c -o (Join-Path $work 'live.test.exe') ./tests/live
docker compose -f deploy/docker-compose.full.yml config -q
go test -race -count=1 -cover ./...
go test -race -count=1 -v -run '^TestM7.*' ./tests/integration ./internal/... ./cmd/worker
git diff --cached --check
```

| 门禁 | 本次结果 |
| --- | --- |
| 格式、静态检查、构建 | `gofmt -l .` 无输出，`go vet`、`go build` 和 live 测试编译均退出 0。本轮未调用外部模型 |
| Compose | 完整配置校验退出 0。Docker Desktop 未运行，未启动或修改任何容器 |
| 全量竞态与泄漏 | 退出 0，无竞态报告，已执行的 `goleak.VerifyNone` 检查均通过。最低覆盖率为 `internal/proxy` 的 87.5% |
| `TestM7HotReloadConcurrency` | 6 个并发请求循环与 12 轮权重更新交错，新增模型并删除旧节点。专项实测 232 次并发请求零异常，已启动的 SSE 返回 `[DONE]`，未变节点保留熔断器与 EWMA 样本。指标出现新上游和模型，旧熔断序列消失 |
| 新模型可用时间 | PUT 成功返回后立即发起首个新模型请求，回环请求完成用时 2.9708 ms。该单次观测包含模拟上游调用，不代表生产延迟分位数 |
| `TestM7KeyLifecycleAndRevocation` | 关掉轮询，鉴权缓存 TTL 设为 1 小时。创建后聊天 200，列表只含前缀，吊销后的下一次请求立即得到 403 和 `api_key_revoked`，恢复及模型限制更新生效 |
| `TestM7TopUpIdempotencyAndUsageStats` | 20 个相同请求只入账 1 次，19 次重放。余额从 100000 到 100300 微美元，换金额或租户返回 409。两租户共 4 次请求，成功 3、错误 1、命中 1、12 Token、10 微美元，汇总、模型和小时维度差额均为 0 |
| `TestM7AdminSecurity`、`TestM7SeparateAdmin` | 缺失和错误令牌均为 401，短令牌校验失败，独立监听时主端口管理页为 404，页面、写入及列表响应未暴露测试上游密钥 |
| `TestM7DockerAdmin` | 在独立 PostgreSQL 16.16 实例上通过。隔离 schema 两次迁移，验证密钥生命周期、20 路并发充值、上游持久化与版本、最后节点保护、SQL 聚合与内存结果逐字段相等 |
| 同步与异常 | TLS 下验证 11 个管理 RPC，覆盖令牌拦截、同步重试、网关与 Worker 缓存更新、失效期间的旧查询、过期版本及非法快照回滚 |
| 公开仓库检查 | 临时目录和构建产物置于仓库外。检查暂存区空白、机器专属路径、个人标识、敏感凭据和前端依赖，保留本地忽略文件 |

`.github/workflows/ci.yml` 的 integration 筛选已包含 `TestM7.*`。本地按完整筛选运行时，PostgreSQL 的 M3、M6、M7 测试通过。未配置独立 Redis 7，`TestM3DockerRedis`、`TestM3DockerGateway`、`TestM4DockerChaos` 与 `TestM6DockerBatchLimits` 按约定跳过。远端 CI 未运行。

### 全量回归的语句覆盖率

除 `cmd/worker` 外，表内包路径均相对 `internal/`。

| 包 | 覆盖率 | 包 | 覆盖率 |
| --- | ---: | --- | ---: |
| adapter | 100.0% | adapter/openai | 96.0% |
| admin | 98.0% | app | 90.9% |
| auth | 98.1% | batch | 91.2% |
| cache | 96.2% | circuitbreaker | 100.0% |
| config | 96.8% | control | 96.5% |
| httpapi | 100.0% | ledger | 92.9% |
| mockllm | 95.3% | observability | 94.6% |
| proxy | 87.5% | queue | 96.7% |
| ratelimit | 98.6% | router | 90.8% |
| upstream | 100.0% | webhook | 89.0% |
| worker | 90.8% | cmd/worker | 89.7% |
