# FluxGate M6 验收记录

2026-12-29，在基线 `37be03a` 上使用 Go 1.27.5、CGO、GCC 和 protoc 37.1 验证。

**本地门禁、远端 CI（PostgreSQL 16 + Redis 7）及双厂商真实模型端到端实测（DeepSeek + 通义千问 DashScope + 思考模式 + 真实跨厂商 Failover）已全部通过。**

## 构建与回归

| 门禁 | 本次结果 |
| --- | --- |
| `gofmt -l .` | 无输出。Go 文件按 LF 检出，避免 Windows 自动换行转换影响检查 |
| `go vet ./...`、`go build ./...` | 均退出 0 |
| `go test -race -cover -count=1 ./...` | 退出 0。未检测到数据竞争，所有执行到的 `goleak.VerifyNone` 检查均通过 |
| `go test -tags=live -c -o <work-dir>/live.test.exe ./tests/live` | 编译通过，产物写入仓库外。另执行了 `go vet -tags=live ./tests/live` |
| `docker compose -f deploy/docker-compose.full.yml config -q` | 退出 0。仅验证配置，未构建或启动镜像 |
| CI 集成筛选命令 | 本地退出 0。19 个 M6 顶层测试通过，3 个 M6 数据库测试与 4 个 M3/M4 Docker 测试跳过 |
| `git diff --cached --check` 与公开内容检查 | 无空白错误，新增内容未包含机器专属路径、用户标识或真实密钥 |

覆盖率按各包自己的语句统计。所有 `internal/...` 包及 `cmd/worker` 共 20 个包均达到 85%。下表列出本次修改的服务和核心包。生成的 protobuf 文件与 SQL 嵌入加载包在无数据库环境下显示 0%，不参与核心包门槛。

| 包 | 覆盖率 | 包 | 覆盖率 |
| --- | ---: | --- | ---: |
| `internal/adapter/openai` | 96.0% | `internal/app` | 92.2% |
| `internal/batch` | 91.2% | `internal/cache` | 96.2% |
| `internal/config` | 98.5% | `internal/control` | 97.3% |
| `internal/ledger` | 91.1% | `internal/observability` | 94.4% |
| `internal/proxy` | 86.9% | `internal/queue` | 96.7% |
| `internal/router` | 94.0% | `internal/webhook` | 89.0% |
| `internal/worker` | 90.1% | `cmd/worker` | 89.7% |

## 计费与流式请求

- `003_m6_production.sql` 为历史记录填入创建时间加 10 分钟，新记录默认 5 分钟，并建立到期预扣和活动批次的部分索引。迁移由嵌入式加载器按文件名顺序执行。
- 同步预扣取 `ledger.reservation_ttl` 和最大上游超时的较大值。Worker 使用 `batch_reservation_ttl`，默认 15 分钟。旧调用与非正 `ttl_ms` 仍用 5 分钟。重复预扣不会延长原到期时间。部署时应覆盖实际请求、重试和排队等待时间。
- 控制面每 30 秒扫描至多 100 条，可通过 `reaper_interval` 和 `reaper_batch_size` 配置。候选查询先释放连接，再按预扣行、租户行顺序逐笔退款。仅计入本次发生的退款。内存时钟、并发回收、模拟 pgx 事务与后台退出由 `TestM6Expiry`、`TestM6PGExpiryRace` 和 `TestM6ReaperLifecycle` 验证。
- `TestM6SSEDisconnect` 使用真实 HTTP 连接和本地模拟上游。客户端读到推理文本和正文两帧后断开。两帧共 8 个 UTF-8 字节，估算输入 4 个 Token、输出 2 个 Token，结算 8 微美元，日志包含 `usage_estimated=true`。同一测试中首包前 503 全额退款。初始 1000，余额 992，已结算 8，预扣 0。
- `TestM6StreamUsage` 覆盖工具函数名与参数、中途错误、纯元数据、写入失败、真实 usage 优先、事件和 TPM 对账。只统计成功写入并刷新的内容。M3 取消测试原本已发出一帧 `hello`，该帧按新规则结算 8 微美元，另三次未发出内容的失败仍全额退款。

## 批处理

- 每租户默认上限 5000 个未完成条目，设为 0 关闭。队列入口超限返回 429 和 `batch_backlog_exceeded`。在写入事务内按租户复查上限，满载时同一幂等键仍可取回原批次。`TestM6ConcurrentAdmission` 验证了并发上限。
- Worker 按 `auth.cache_ttl` 缓存密钥策略。已吊销的密钥以 403 终止。批处理独立使用 `batch:<key_id>`，RPM、TPM 默认各取原限额的 0.5 倍，非零限额至少为 1。每条实际路由另检查 `upstream:<name>`。0 表示不限。若单条请求估算超过桶容量，补充速率无法使其通过，应调高限额或减小请求的 `max_tokens`。
- `TestM6DeferFencing`、`TestM6WorkerAdmission`、`TestM6BatchLimits` 使用内存账本、miniredis 和可控时钟。RPM 和 TPM 两组均在 `max_retries=1` 下触发退避，旧租约被拒绝，退避项的 attempt 回退到 0，无新增预扣和上游调用。补充额度后每组完成 2 条，死信 0，余额 86，结算 14，差额 0。
- 新指标为 `fluxgate_billing_expired_reservations_total`、`fluxgate_billing_estimated_settlements_total` 和 `fluxgate_worker_ratelimit_deferrals_total`。分别抓取控制面、网关和 Worker。控制面与 Worker 可用 `-metrics-addr` 指定独立监听地址。

## 安全与协议

- `TestM6ScalarSecrets` 验证 YAML 解析后的字符串展开、默认值、缺失变量拒绝、换行注入防护和脱敏副本。只记录 `Config.Redacted()`。网关和 Worker 都测试了需要密码的 Redis 连接。
- `TestM6ControlTLS` 使用临时证书进行真实回环 TLS 与双向 TLS 握手。缺失或错误的 Bearer Token 得到 `Unauthenticated`，正确凭据可查询策略、预扣及回收。健康检查豁免 Token，双向 TLS 仍要求客户端证书。服务端使用独立的证书与私钥，配置 `control.tls_ca_file` 后验证客户端证书。客户端使用自己的 CA、服务器名及可选证书对。控制面支持 `-config`，非空 `FLUXGATE_CONTROL_AUTH_TOKEN` 覆盖服务器 Token。生产环境应启用 TLS 并将控制面限制在私网。
- `TestM6Signature` 独立计算 HMAC-SHA256，验证时间戳、原始正文、篡改及双向时间窗。接收端可调用 `webhook.VerifySignature`，并按批次 ID 幂等处理窗口内重试。
- `TestM6MetricsAndBacklog` 验证主端口与独立指标端口的 Token 校验、独立模式下主端口 404、端口冲突与默认 65536 字节请求头限制。`Dockerfile` 安装根证书并保留非 root 用户。`deploy/fluxgate.yaml` 已显式关闭模拟头。
- `TestM6ProviderProtocol` 和 `TestM6MappedBodyAndInlineError` 使用本地模拟上游，验证每次尝试单独映射模型、扩展头、调用方请求不变、思考内容原样透传、SSE 字符串及数字错误码。显式映射的逻辑模型遇到首包前 401 时允许换用独立凭据的备用上游，普通模型保持原有 4xx 行为。模拟切换得到 `X-FluxGate-Attempts=2` 和 `X-FluxGate-Upstream-Model=qwen-plus`。

## 真实模型

示例见 [gateway.live.example.yaml](../configs/gateway.live.example.yaml)。DeepSeek 已[公告停用旧模型名](https://api-docs.deepseek.com/zh-cn/news/news260424/)，示例将 `chat-default` 和 `deepseek-reasoner` 映射到[当前 API 的 deepseek-flash](https://api-docs.deepseek.com/)。推理测试显式发送 `thinking.type=enabled`。该逻辑别名不代表实际运行了历史 R1 模型。备用路由使用 DashScope 的 `qwen-plus`。

执行 `go test -race -tags=live -count=1 -v ./tests/live`（开启 `DEEPSEEK_REASONER_TEST=1`，配置 `DEEPSEEK_API_KEY` 与 `DASHSCOPE_API_KEY`）。全部 7 个真实子用例一次性通过，总耗时 7.696s，无竞态与泄漏。以下金额为测试网关按示例单价计算的微美元，厂商实际账单以厂商计费记录为准。流式 TTFT 从客户端发送请求计至读到第一个非空正文或推理片段，仅代表单次实测。

| 用例 | 路由与映射 | 结果 |
| --- | --- | --- |
| DeepSeek 非流式 | `chat-default` → `deepseek-flash`（`Attempts=1`） | 上游 usage 59 Token，网关结算 74 µUSD，对账差额 0 |
| DeepSeek SSE | `chat-default` → `deepseek-flash`（`Attempts=1`） | TTFT 360.0448 ms，usage 59 Token，网关结算 74 µUSD，对账差额 0 |
| DeepSeek 思考模式非流式 | `deepseek-reasoner` → `deepseek-flash`（`thinking.type=enabled`） | `content` 与 `reasoning_content` 均完整透传，usage 59 Token，结算 74 µUSD，对账差额 0 |
| DeepSeek 思考模式 SSE | `deepseek-reasoner` → `deepseek-flash`（`thinking.type=enabled`） | TTFT 478.2872 ms，`delta.content` 与 `delta.reasoning_content` 完整透传，usage 59 Token，结算 74 µUSD，对账差额 0 |
| 通义千问非流式 | `qwen-plus` → `qwen-plus`（DashScope，`Attempts=1`） | 上游 usage 26 Token，网关结算 28 µUSD，对账差额 0 |
| 通义千问 SSE | `qwen-plus` → `qwen-plus`（DashScope，`Attempts=1`） | TTFT 546.9913 ms，usage 26 Token，网关结算 28 µUSD，对账差额 0 |
| 真实跨厂商 Failover（SSE） | `chat-default`：主上游 DeepSeek 故意配无效密钥 → 首包前切至通义千问 `qwen-plus`（`Attempts=2`） | `HTTP 200`，`X-FluxGate-Upstream=dashscope`，`X-FluxGate-Upstream-Model=qwen-plus`，切换含重试 TTFT 686.704 ms，usage 26 Token，结算 28 µUSD，对账差额 0 |

直接加载双厂商模板需要同时提供 `DEEPSEEK_API_KEY` 与 `DASHSCOPE_API_KEY`。带 `live` 标签的测试可按厂商独立运行，可能产生实际费用。常规 CI 仅编译该测试包。

## 复现与真实数据库补验

在 `<repo-root>` 中运行，选用仓库外、有足够空间的独立 `<work-dir>`。以下 PowerShell 命令将 Go 缓存、临时文件与测试二进制放在该目录。结束后可删除本次专用工作目录。

```powershell
$work = '<work-dir>'
$env:GOCACHE = Join-Path $work 'cache'
$env:GOTMPDIR = Join-Path $work 'tmp'
New-Item -ItemType Directory -Force -Path $env:GOCACHE,$env:GOTMPDIR | Out-Null
$env:TEMP = $env:GOTMPDIR
$env:TMP = $env:GOTMPDIR
$env:CGO_ENABLED = '1'
gofmt -l .
go vet ./...
go build ./...
go test -race -cover -count=1 ./...
go test -tags=live -c -o "$work/live.test.exe" ./tests/live
docker compose -f deploy/docker-compose.full.yml config -q
```

上述 3 个 `TestM6Docker*` 用例及 M3/M4/M5 回归已由 GitHub Actions CI（Ubuntu + `postgres:16-alpine` + `redis:7-alpine`）全部实跑通过、0 跳过。本机若安装了 Docker Desktop，同样可用下方命令独立复现。下列流程仅使用专用测试服务。M3、M4 使用 `FLUXGATE_TEST_*` 环境变量，M6 也接受 `FLUXGATE_PG_DSN` 和 `FLUXGATE_REDIS_ADDR`。请使用空的测试数据库与 Redis 实例。

```powershell
docker info
try {
    docker compose -p fluxgate-m6-test -f deploy/docker-compose.yml up -d --wait
    if ($LASTEXITCODE) { throw 'Services unavailable' }
    $env:FLUXGATE_TEST_PG_DSN = 'postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
    $env:FLUXGATE_TEST_REDIS_ADDR = '127.0.0.1:16379'
    go test -race -count=1 -cover ./...
    if ($LASTEXITCODE) { throw 'Full regression failed' }
    go test -race -count=1 -v -run '^(TestM3Docker.*|TestM4DockerChaos|TestM5.*|TestM6.*)$' ./tests/integration ./internal/... ./cmd/worker
    if ($LASTEXITCODE) { throw 'Integration failed' }
} finally {
    docker compose -p fluxgate-m6-test -f deploy/docker-compose.yml down -v
    docker ps -aq --filter label=com.docker.compose.project=fluxgate-m6-test
    docker volume ls -q --filter label=com.docker.compose.project=fluxgate-m6-test
}
```

三个 `TestM6Docker*` 用例各自创建隔离的 PostgreSQL schema，运行两次迁移并在结束后删除该 schema。预期结果如下。

| 用例 | 待验证的断言 |
| --- | --- |
| `TestM6DockerReaper` | 通过数据库阻塞关系确认结算先锁住预扣行。只回收 1 笔，保留 2 笔结算，余额 88，结算 12，差额 0 |
| `TestM6DockerSSEDisconnect` | 核对数据库中的估算结算、首包前退款与 usage 事件 |
| `TestM6DockerBatchLimits` | 独立 Redis 前缀下验证 429、RPM 和 TPM 无损重排、每组 2 条完成、0 死信、0 对账差额 |

应同时检查 M3 真实账本、Redis、网关用例和 M4 双进程故障恢复测试没有被跳过。清理成功后，两条项目资源查询都应为空。
