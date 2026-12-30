# FluxGate

**用 Go 构建的 OpenAI 兼容 LLM 网关。** 一个入口支持 JSON、逐帧 SSE 和异步批处理。网关决定走哪个上游，控制面管余额和用量，Worker 在进程崩溃后接管未完成的任务。

[本地体验](#本地启动) · [全栈启动](#全栈启动) · [性能与火焰图](docs/performance-report.md) · [管理控制台与验收记录](docs/M7-acceptance.md) · [厂商余额与低余额告警](docs/M8-acceptance.md)

## 核心设计

- **首帧决定重试边界。** 预读第一条可解码事件，提交前可切换上游，提交后逐帧 Flush。1,000 条已建立的并发流随机断开后，上游剩余活跃请求为 0。
- **热点请求共享计算，账务独立。** 租户隔离 L1/L2，取消隔离 SingleFlight 保留其他等待者。100 个同键请求在本机只触发 1 次推理。
- **推理可重试，扣款有凭证。** Redis Lua 同时检查 RPM 与 TPM，PostgreSQL 保存预扣、结算和退款回执。Worker 强杀测试中，接管项执行 2 次，结算 1 次。
- **运行状态可以复核。** 独立 Prometheus 注册表、Grafana 九个面板、W3C Trace Context、结构化日志和仅回环监听的 pprof。请求路径、数据库结果和剖析数据可分别验证。

## 架构

```mermaid
flowchart LR
    C["OpenAI 客户端"] -->|JSON / SSE| G
    C -->|批次 API| B
    subgraph Data["数据面"]
        G["Gateway · 鉴权与限流"] --> L["L1 / L2 · SingleFlight"]
        L -->|MISS| R["EWMA / SWRR · 熔断"]
        G -->|流式与旁路| R
        R --> U["OpenAI 兼容上游 / MockLLM"]
    end
    subgraph Control["控制面"]
        A["Control · gRPC 账本"] --> P[("PostgreSQL")]
        F["有界 Usage Flusher"] -->|批量 RPC| A
    end
    G -->|验钥 / 预扣 / 结算 / 退款| A
    G --> F
    G --> D[("Redis")]
    L --> D
    subgraph Batch["异步批处理"]
        B["Gateway · 批次与幂等键"] --> Q["优先队列 · 租约与死信"]
        Q --> W["Worker · 执行与修复"]
        W --> H["Webhook"]
    end
    B --> P
    B -->|验钥| A
    Q --> D
    W --> P
    W --> A
    W -->|独立路由实例| U
    subgraph Obs["可观测性"]
        M["Prometheus"] --> V["Grafana"]
        T["OpenTelemetry · stdout / OTLP HTTP"]
        PP["pprof · 各进程回环端口"]
    end
    G -.->|metrics| M
    W -.->|metrics| M
    G -.-> T
    W -.-> T
    A -.-> T
    G -.-> PP
    W -.-> PP
    A -.-> PP
```

## 里程碑

| 里程碑 | 主要技术 | 可以复核的结果 |
| --- | --- | --- |
| [M1 · 流式代理](docs/M1-acceptance.md) | net/http、JSON v2、SSE、Context | 1,000 条并发流全部取消，goleak 通过 |
| [M2 · 高可用](docs/M2-acceptance.md) | 环形桶、半开代次、EWMA、平滑加权、LRU | 延迟反转前后，快节点各收到 47/50 次请求 |
| [M3 · 多租户账本](docs/M3-acceptance.md) | gRPC、Redis Lua、PostgreSQL、SendBatch | 双网关 200 条事件，结算 992 微美元，差额为 0 |
| [M4 · 批处理](docs/M4-acceptance.md) | 七个 Lua 原语、双层 Fencing、修复扫描 | 在途 Worker 被强杀后接管成功，悬挂预扣为 0 |
| [M5 · 观测与交付](docs/M5-acceptance.md) | Prometheus、Grafana、OpenTelemetry、pprof、Compose、CI | 两轮全量竞态回归通过，观测包覆盖率均为 97.1% |
| [M6 · 生产加固](docs/M6-acceptance.md) | 预扣过期回收、批次无损限流、TLS/HMAC 和双厂商适配 | DeepSeek + 通义千问实测及真实跨厂商 Failover（686.7 ms）0 差额对账，PG16/Redis7 CI 全绿 |
| [M7 · 动态控制面](docs/M7-acceptance.md) | Go 内嵌控制台、原子路由快照、版本同步 | 本机密钥吊销即时生效，同一充值编号并发提交 20 次只入账一次 |
| [M8 · 厂商余额与告警](docs/M8-acceptance.md) | DeepSeek 余额探活、纯 Go 阿里云 ACS3-HMAC-SHA256、singleflight、分上游统计与五项 Prometheus 低余额指标 | 零新增 Go 依赖；DeepSeek + 阿里云 BSS 实网全通，控制台支持实时余额与官网充值跳转，23 个核心包覆盖率 87.7%–100%，PG16/Redis7 CI 全绿 |

## 性能摘要

| 本机对照场景 | Before | After | 变化 |
| --- | ---: | ---: | ---: |
| JSON 串行平均耗时 | 807,374 ns/op | 446,846 ns/op | −44.65% |
| 5 个内容分片 SSE 平均耗时 | 1,483,290 ns/op | 1,016,636 ns/op | −31.46% |
| 100 并发同键回源次数 | 100 | 1 | −99% |
| PostgreSQL 16.16 写入 500 条事件 | 229.989 events/s | 6,813.122 events/s | 29.62 倍 |

Windows amd64 上的回环测量。代理数据取三轮中位数，数据库吞吐含尾批排空。同步提交 P99 为 8.3485 ms，异步入队 P99 为 1 µs，确认点不同。详见[原始命令输出、统计口径及 CPU 火焰图](docs/performance-report.md)。这些结果不能直接外推在线模型的容量。

## 本地启动

如需管理上游、密钥、租户和用量，请参阅[控制台启动与安全配置](docs/M7-acceptance.md)。控制台默认关闭。

使用 Go 1.27.5 或更高版本。一分钟体验只访问本机 Mock，无需模型账户或 API Key。在仓库根目录运行以下命令。

```powershell
go run ./cmd/allinone
```

若 8080 被占用，可先执行 `$env:FLUXGATE_LISTEN_ADDR = '127.0.0.1:18080'` 并同步替换下文的网关端口。默认网关监听 `127.0.0.1:8080`，Mock 监听 `127.0.0.1:9090`。启动时会打印实际地址和 curl 示例。另开 PowerShell 窗口执行下面的命令。把 JSON 从标准输入传给 `curl.exe` 可以保留 Windows PowerShell 5.1 中的双引号。

```powershell
curl.exe -sS http://127.0.0.1:8080/v1/models
$chat = '{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":true}}'
$chat | curl.exe -sS -N http://127.0.0.1:8080/v1/chat/completions -H 'Content-Type: application/json' --data-binary '@-'
```

正常情况下，客户端依次收到 5 个内容分片、1 个带 Usage 的分片和 `data: [DONE]`。将 `stream` 设为 `false` 并去掉 `stream_options` 即可请求普通 JSON 响应。按 Ctrl+C 时，网关会先停止接收新聊天，在排空时限内等待在途请求完成。

要演示主备切换，先退出 `allinone`，在三个终端分别运行下面的命令。先确认普通聊天返回 200，再停止 9090 上的主节点，下一次未缓存的请求会切到 9091 上的备用节点。

```powershell
go run ./cmd/mockllm -addr 127.0.0.1:9090
go run ./cmd/mockllm -addr 127.0.0.1:9091
go run ./cmd/gateway -config configs/gateway.example.yaml
```

## 全栈启动

[完整 Compose](deploy/docker-compose.full.yml) 将四个 Go 程序打包到同一个非 root Alpine 镜像，另启 Redis、PostgreSQL、Prometheus 与 Grafana。先退出 `allinone`，释放 Mock 使用的 9090。本例将宿主机网关映射到 18080，容器内仍为 8080。省略 `FLUXGATE_GATEWAY_PORT` 时，对外默认使用 8080。

```powershell
$env:FLUXGATE_GATEWAY_PORT = '18080'
docker compose -f deploy/docker-compose.full.yml up -d --build --wait
$base = 'http://127.0.0.1:18080'
$headers = @{Authorization = 'Bearer fluxgate-local-demo'}
$body = '{"model":"mock-gpt","messages":[{"role":"user","content":"demo"}],"temperature":0}'
1..2 | ForEach-Object {
    $r = Invoke-WebRequest -UseBasicParsing "$base/v1/chat/completions" -Method Post -ContentType application/json -Headers $headers -Body $body
    $r.Headers['X-FluxGate-Cache']
    $r.Headers['X-Trace-ID']
}
$b = Invoke-RestMethod "$base/v1/batches" -Method Post -ContentType application/json -Headers $headers -Body ('{"items":[' + $body + ']}')
Invoke-RestMethod "$base/v1/batches/$($b.batch_id)" -Headers $headers
curl.exe -sS "$base/metrics"
curl.exe -sS http://127.0.0.1:9093/healthz
docker compose -f deploy/docker-compose.full.yml logs --tail 40 gateway worker control
```

新建空环境会先 MISS 再 HIT。批次返回 202 后异步执行，可重复最后的查询直到终态。访问 [Grafana](http://127.0.0.1:3000/) 和 [Prometheus Targets](http://127.0.0.1:9090/targets)，确认 gateway 和 worker 均为 UP。采集间隔为 5 秒，速率图需要多个采样点。发送流式请求才有 TTFT 数据。演示凭证、匿名只读面板、stdout 全采样和明文控制面仅供受信本机使用。

```powershell
docker compose -f deploy/docker-compose.full.yml down
```

上述命令保留数据库和 Redis 数据卷。空库重跑时仅对可丢弃的演示环境追加 `-v`。

### 观测入口与安全边界

| 入口 | 配置和口径 |
| --- | --- |
| [Gateway /metrics](internal/observability/metrics.go) | 支持 `server.metrics_token` Bearer 鉴权与 `server.metrics_listen_addr` 独立内网端口隔离。方法、路由模板、状态、已配置模型、上游和缓存状态作为请求标签；动态采集熔断状态与 5 项上游余额/低余额告警指标（抓取零网络 I/O）。未知模型归为 unknown，Token 跳过缓存与合并跟随者 |
| Worker | `-metrics-addr 127.0.0.1:9093` 开启独立 `/healthz` 和 `/metrics`，默认关闭。队列深度按抓取时的 Redis 状态读取，采集失败时 `fluxgate_queue_scrape_success` 为 0，避免将故障显示成空队列 |
| [分布式追踪](internal/observability/tracing.go) | `tracing.enabled` 默认关闭。开启后按 W3C traceparent 关联 HTTP、供应商调用和 gRPC。`X-Trace-ID` 与访问日志 `trace_id` 一致。Worker 每次执行独立创建 `worker.execute` |
| [独立 pprof](internal/observability/pprof.go) | `pprof.enabled` 默认关闭。启用后访问 `http://127.0.0.1:6060/debug/pprof/`，可运行 `go tool pprof -http=127.0.0.1:6061 http://127.0.0.1:6060/debug/pprof/profile?seconds=15`。仅接受 127.0.0.1、[::1] 或 localhost。同机多进程要分配不同端口 |

在各进程的 `-config` 文件中设置 `tracing.service_name`、`tracing.sample_ratio`（默认 1.0，父级优先）和 `tracing.exporter`。`none` 只在进程内创建追踪上下文，`stdout` 输出 Span，`otlp_http` 可用完整 `tracing.endpoint`，如 `http://127.0.0.1:4318/v1/traces`。Control 仅在显式传入 `-config` 时读取追踪和 pprof 设置。完整编排使用 stdout，外接 OTLP Collector 时需自行提供可达地址。

## 启用 M3

将 [示例配置](configs/gateway.example.yaml) 复制成 `configs/gateway.yaml`，把 `auth.enabled` 改为 `true`。本地单进程可保留空的 `redis.addr`，使用内存账本、本地限流和 L1 缓存。在请求终端用 PowerShell 生成一次性演示密钥。下面的命令只显示 SHA-256 小写十六进制摘要，密钥保存在当前终端的 `$key` 变量中。

```powershell
$key = [Guid]::NewGuid().ToString('N')
$sha = [Security.Cryptography.SHA256]::Create()
[BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($key))).Replace('-', '').ToLowerInvariant()
$sha.Dispose()
```

另开一个服务终端，执行 `$env:FLUXGATE_BOOTSTRAP_KEY_HASH = Read-Host 'SHA-256'` 并粘贴上一步的摘要。单机演示可直接执行 `go run ./cmd/allinone -config configs/gateway.yaml`，然后跳到第 3 步。要使用独立控制面和真实中间件，将 `redis.addr` 设为 `127.0.0.1:16379`，按下面的顺序在仓库根目录启动。

1. 在设置了摘要的服务终端启动 Redis、PostgreSQL 和控制面。

   ```powershell
   docker compose -f deploy/docker-compose.yml up -d --wait
   $env:FLUXGATE_PG_DSN = 'postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
   go run ./cmd/control -listen 127.0.0.1:9092
   ```

2. 另开两个终端，分别运行 `go run ./cmd/mockllm -addr 127.0.0.1:9090` 和 `go run ./cmd/gateway -config configs/gateway.yaml`。
3. 回到生成密钥的请求终端。不要把正式密钥写进配置文件或命令历史。

   ```powershell
   $headers = @{Authorization = "Bearer $key"}
   Invoke-RestMethod http://127.0.0.1:8080/v1/models -Headers $headers
   $body = '{"model":"mock-gpt","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":8}'
   1..2 | ForEach-Object {
       $r = Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8080/v1/chat/completions -Method Post -ContentType application/json -Headers $headers -Body $body
       $r.Headers['X-FluxGate-Cache']
   }
   ```

首次使用空缓存应依次看到 `MISS` 与 `HIT`。结束时先用 Ctrl+C 停网关，等事件排空，再停控制面和 Mock。临时测试库可用 `docker compose -f deploy/docker-compose.yml down -v` 删除容器和数据卷。

控制面读取 `FLUXGATE_PG_DSN` 后会自动迁移，未设置时使用内存存储。`FLUXGATE_BOOTSTRAP_KEY_HASH` 只用于本地初始化 `demo` 租户（10 USD、120 RPM、120,000 TPM）。已有密钥不会因重启重新启用。独立租户可通过 `ledger.Provisioner.SeedKey` 初始化，或按 [迁移表结构](migrations/001_init.sql) 写入租户和密钥摘要。演示控制面使用明文 gRPC 和标准健康检查，只应放在受信网络内。Compose 仅绑定本机回环端口。

### 鉴权、限流与账务语义

- 鉴权开启后，聊天和模型列表要求单个 `Authorization: Bearer <key>`，两个探针保持开放。密钥无效返回 401，吊销或越权模型返回 403。模型列表按允许范围过滤。成功验证结果默认缓存 10 秒，因此吊销最多有一个缓存周期的延迟。日志包含 `tenant_id` 和 `cost_micros`。客户端自带的 `X-Request-ID` 仅作跟踪，账务使用服务端生成的 `X-FluxGate-Usage-ID`，避免重复跟踪 ID 绕过扣款。
- 每把密钥共享两只连续补充的令牌桶，某维限额为 0 表示该维不限。Redis 使用服务器时间，Lua 在单次调用中检查 RPM 与预估 TPM。超限返回 429、`Retry-After` 及 `X-RateLimit-Remaining-Requests`、`X-RateLimit-Remaining-Tokens`。默认 `local_fallback` 在故障时使用进程内独立额度，跨实例全局上限在降级期间无法保证。`fail_open` 放行，`fail_closed` 拒绝。空 Redis 地址也走所选降级策略。
- `pricing.default` 给出每千 Token 的整数微美元单价，`pricing.models.<模型名>` 可分别覆盖 `prompt_micros_per_1k` 和 `completion_micros_per_1k`。每条消息按角色、内容与扩展字段每 4 字节向上取整再加 1 个 Token 估算，加上 `max_tokens` 或 `pricing.default_max_tokens`。输入与输出费用相加后向上取整到微美元。估算与模型分词结果可能有差异。
- 余额不足返回 402 `insufficient_quota`。仅回源者预扣，共享加载跟随者和缓存命中均记录零费用。SSE 自动请求用量帧。按上游用量退差额或补扣，补扣最多用尽可用余额。预扣记录保留真实计价金额，账户累计与事件费用记录实际扣款。上游未提供用量时全额退回，接入前需确认供应商支持用量上报。
- 每个通过限流的聊天请求产生一条事件，默认队列容量 4096，满 64 条或到 500 ms 批量提交。满队列会等待，停机先等请求完成再排空。终态 RPC 或批写瞬态故障按幂等 ID 有限重试，耗尽后停机会报告错误。内存队列不提供进程崩溃或长期断连下的持久投递保证。

## 请求路径

```text
HTTP client → Trace → Request ID → Access log → Panic recovery → optional auth + RPM/TPM
                                                          ↓
                             eligible JSON → tenant L1 / Redis L2 → HIT
                                                          ↓ MISS + singleflight
                                      SSE / bypass → reserve → router → breaker
                                                          ↓
                                              OpenAI client → upstream
                                                          ↓
                           JSON / SSE Flush → settle or refund → usage batch
```

| 端点 | 行为 |
| --- | --- |
| `POST /v1/chat/completions` | 支持 JSON 和 SSE，保留额外字段。请求体上限为 2 MiB |
| `GET /v1/models` | 返回配置中的模型，去重并按名称排序 |
| `GET /metrics` | 免鉴权的 Prometheus 采集入口 |
| `GET /healthz` | 存活时返回 200，排空期间继续提供探针 |
| `GET /readyz` | 正常返回 200，进入排空后返回 503，排空完成后关闭监听 |

- 每个上游有独立的 HTTP 客户端与连接池，支持 HTTP/2。追踪开启时注入 W3C 追踪头，另转发请求 ID 和允许的 `X-Mock-*` 头，上游鉴权使用配置中的 `api_key`。将 `proxy.allow_mock_headers` 设为 `false` 可禁止向所有上游转发 Mock 头，`X-Request-ID` 始终保留。
- SSE 每次读取一条 `data:` 记录，编码后立即写出和 Flush。读写缓冲按需从 `sync.Pool` 借用。支持省略 `choices` 的纯 Usage 分片。单行上限为 8 MiB，非流式上游响应上限为 16 MiB。
- 客户端取消时，独占请求立即关闭上游响应体，共享请求等最后一名等待者离开后取消。首帧发送前若无法恢复，返回 OpenAI 风格的 JSON 错误。首帧发送后若上游异常中断，客户端会收到含 `error` 的 SSE 事件，流随即结束，省略 `[DONE]`。客户端应检查结束标记。
- 429、5xx 和网络超时对应 `retryable=true`，400、401、403、404 对应 `false`。只在尚未向客户端提交成功响应且客户端仍在线时重试。
- `log/slog` 记录请求 ID、方法、路径、状态、流式标记、模型、上游、尝试次数 `attempts`、缓存状态 `cache_status`、首帧耗时、总耗时、三项 Token 计数和错误码。`ttft_ms` 从请求进入访问日志中间件计时，到网关收到首个分片为止。无分片时为 0，缺失的 Usage 计数也为 0。

## 配置

参照 [示例配置](configs/gateway.example.yaml) 创建 `configs/gateway.yaml`，该本地文件已加入 Git 忽略列表。`gateway` 用 `-config` 指定文件，环境变量 `FLUXGATE_LISTEN_ADDR`、`FLUXGATE_LOG_LEVEL` 覆盖文件值。启动前会校验字段、监听端口、上游地址、模型及正数超时。时长使用 `5s`、`2m` 等 Go 格式。

- `base_url` 应包含 API 前缀，如 `https://example.com/v1`。适配器追加 `/chat/completions`。
- 同一模型优先使用 `priority` 最小的健康组，同组候选全部不可用或已尝试后才降级。`weight` 须为正整数。
- `timeout` 覆盖一次请求的完整上游生命周期，含读流。`shutdown_drain_timeout` 到期后强制关闭剩余连接。
- `allinone` 保留全部上游。默认仅为名为 `local-mock` 的条目启动内嵌 Mock。使用[双厂商配置](configs/gateway.live.example.yaml)时，显式传入 `-mock-addr 127.0.0.1:0` 可额外添加本地 Mock，`-mock-addr=` 则禁用内嵌监听。真实模型请求可能产生费用，余额查询和官网充值入口见 [M8 验收记录](docs/M8-acceptance.md)。

### 路由、故障转移与熔断

M1 YAML 可直接加载。省略的 M2 字段按[示例配置](configs/gateway.example.yaml)补齐，显式设置的 `false` 保留。示例中的 `proxy.allow_mock_headers` 默认为 `true`，接入外部流量时建议关闭。

- `routing.strategy` 默认 `ewma`。成功请求用本次上游总耗时更新延迟，成功的流只取本次上游首帧耗时。第一条样本作为初值，随后取 `0.3 × 本次 + 0.7 × 旧值`。调度权重为 `weight / max(延迟毫秒数, 1)`。未采样和半开节点使用同组可用节点的延迟中位数，缺少样本时使用下限。可调 `ewma_alpha`、`ewma_floor_ms`，或选 `weighted_rr` 直接按配置权重平滑轮询。
- `routing.max_attempts` 默认 2，含第一次请求。每个上游最多尝试一次。流建立失败、首帧前超时、断流或无有效分片都可切换。提交首帧后绝不重试。模型未知时返回 404 `model_not_found`，起始无健康候选时返回 503 `all_upstreams_unavailable`。已有失败请求且没有其他可尝试节点时保留最后一次上游错误。
- `circuit_breaker` 默认开启。每个上游独立统计最近 10 秒的 10 个时间桶。样本达到 10 个且失败率达到 50%，或连续失败 5 次时熔断。默认 15 秒后可半开，最多同时探测 3 次，连续成功 2 次后清空旧统计并关闭熔断，任一探测可重试失败立即重开。不可重试的 4xx 和客户端取消只释放名额。可将 `slow_call_threshold` 从默认 `0s` 改为正时长，超过该时长的成功调用也计入失败统计，客户端仍收到成功响应。

### 缓存与响应头

L1 缓存默认开启，最多 1,024 个响应、32 MiB 的响应体，TTL 为 60 秒。按最近最少使用顺序淘汰，读取时清理过期项，单个响应超过容量时跳过存储。键取模型、消息、温度、最大 Token 数和额外参数的规范 JSON 的 SHA-256，嵌套对象的字段顺序不影响命中。鉴权开启后按租户隔离缓存和共享加载。配置 Redis 地址后，L1 未命中时查询共享 L2，按剩余有效期回填 L1。L2 读写错误放行，默认操作超时 100 ms。

- 仅非流式请求可缓存。默认需要显式 `temperature: 0` 或请求头 `X-FluxGate-Cache: enable`。设置 `cache.require_zero_temp: false` 可放宽温度条件。`Cache-Control: no-cache` 或 `X-FluxGate-Cache: bypass` 优先跳过读写和合并。
- 同键未命中请求共享一次上游调用，允许首个调用者独立取消。上游错误只传给当批等待者，不写缓存。键不包含请求头，测试故障时可显式绕过缓存。

| 聊天响应头 | 含义 |
| --- | --- |
| `X-FluxGate-Upstream` | 最终尝试的上游名。L1 命中时为 `cache`，未选中上游时为空 |
| `X-FluxGate-Attempts` | 发起的上游请求次数。缓存命中为 0，合并请求由发起者计数，其他等待者为 0 |
| `X-FluxGate-Cache` | `HIT` 读到缓存，`MISS` 首次加载或加入共享请求，`BYPASS` 绕过 |

可用以下命令在新启动的 `allinone` 上连续请求两次，检查响应头从 `MISS` 变为 `HIT`。

```powershell
$payload = '{"model":"mock-gpt","messages":[{"role":"user","content":"cache demo"}],"temperature":0}'
1..2 | ForEach-Object {
    $payload | curl.exe -sS -i http://127.0.0.1:8080/v1/chat/completions -H 'Content-Type: application/json' --data-binary '@-'
}
```

## 注入故障

Mock 和网关都支持以下请求头，每次覆盖仅对当前请求生效。默认 Mock 的 Token 数为确定性的测试值。

| 请求头 | 默认值 | 含义 |
| --- | ---: | --- |
| `X-Mock-TTFT-Ms` | 0 | 首帧等待毫秒数 |
| `X-Mock-Chunk-Delay-Ms` | 80 | 相邻分片间隔毫秒数 |
| `X-Mock-Chunk-Count` | 5 | 内容分片数，另有 Usage 和结束标记 |
| `X-Mock-Status` | 200 | 指定 429、500、503 等错误状态 |
| `X-Mock-Drop-After-Chunks` | 0 | 0 关闭断流。正数 N 表示第 N 帧后通过 HTTP/1.1 Hijack 关闭 TCP 连接 |

使用前文的 `$chat` 可复现中途断流。

```powershell
$chat | curl.exe -sS -N http://127.0.0.1:8080/v1/chat/completions -H 'Content-Type: application/json' -H 'X-Mock-Drop-After-Chunks: 2' --data-binary '@-'
```

## 启用 M4 批处理

沿用上面的 M3 独立控制面和 Mock。Gateway 与 Worker 使用同一份 `configs/gateway.yaml`，设置 `batch.enabled: true`、`redis.addr: "127.0.0.1:16379"`。需要计费时设置 `auth.enabled: true` 并启动共享 Control。保持各进程的计价配置一致。每个进程都要能访问同一个 PostgreSQL 数据库，首次启动会自动执行迁移。

在 Gateway 和 Worker 各自的 PowerShell 窗口设置连接字符串，再分别运行对应命令。

```powershell
$env:FLUXGATE_PG_DSN = 'postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
# 窗口一
go run ./cmd/gateway -config configs/gateway.yaml
# 窗口二
make worker
.\bin\worker.exe -config configs/gateway.yaml -worker-id worker-1 -concurrency 4
```

多副本使用不同的 `-worker-id`，省略时自动生成。`-pg-dsn` 可覆盖环境变量，`-redis-addr` 和 `-control-addr` 可覆盖 YAML。显式指定 `-control-addr` 会启用 Control 客户端。`-lease-ttl`、`-promote-interval`、`-reclaim-interval`、`-backoff-base`、`-backoff-max` 和 `-shutdown-timeout` 接受 Go 时长。停机时先停止领取新任务，默认给在途任务 30 秒，超时未确认的任务等待租约回收。

在 M3 的请求终端执行以下示例。未启用鉴权时删去 Authorization 字段。

```powershell
$url = 'http://127.0.0.1:8080/v1/batches'
$headers = @{ Authorization = "Bearer $key"; 'Idempotency-Key' = [guid]::NewGuid().ToString('N') }
$item = @{ model = 'mock-gpt'; messages = @(@{ role = 'user'; content = 'hello' }); max_tokens = 8 }
$body = @{ priority = 'default'; items = @($item, $item) } | ConvertTo-Json -Depth 8
$b = Invoke-RestMethod $url -Method Post -Headers $headers -ContentType application/json -Body $body
$id = $b.batch_id
Invoke-RestMethod "$url/$id" -Headers $headers
(Invoke-RestMethod "$url/$id/results" -Headers $headers).items
# 可选，取消尚未终结的子项
Invoke-RestMethod "$url/$id/cancel" -Method Post -Headers $headers
```

- 提交返回 HTTP 202。`items` 默认允许 1 至 1000 条非流式聊天请求，单条最多 2 MiB，整批最多 32 MiB。按 `high`、`default`、`low` 严格优先，同级先进先出。持续高优先级流量可能让低优先级等待。`max_retries` 默认 3，包含首次领取。
- 同一租户重复提交同一个非空 `Idempotency-Key` 会返回原批次。提交中途 Redis 不可用时可能收到 503，此时应沿用原键重试，Worker 也会补齐已落库的缺失任务。其他租户读取、查结果或取消均返回 404。
- 结果按 `item_index` 排列。批次有成功项时终态为 `completed`，需同时核对 `failed_items`。全部失败为 `failed`，存在取消项时为 `canceled`。普通重试共用固定的 `batch:<batch_id>:item:<index>` 账务 ID。上游请求可能重发，结算和用量事件按该 ID 幂等处理。
- 可在提交体中指定 `webhook_url`。仅首次推进至终态的提交方投递 POST，包含 `X-FluxGate-Batch-ID`。网络错误、429 和 5xx 最多尝试三次，接收端应按批次 ID 去重。默认禁止本地和私网地址、重定向与环境代理。本机调试需同时在 Gateway 和 Worker 设置 `batch.allow_loopback_webhook: true`。
- 运维代码可使用 [queue.Queue](internal/queue/queue.go) 的 `Stats`、`InspectTask`、`DLQList` 和 `ReplayDLQ`。先确认原子项为 `failed`，再重放。重放沿用 Redis 任务 ID，重置领取次数，创建新批次 `<原批次ID>_r<子项索引>_<重放代数>`，保留历史失败结果和退款记录。可按新批次 ID 查询结果。

## 测试和性能基线

竞态检测需要与 Go 兼容的 C 编译器。Windows 可使用 MinGW-w64 GCC。PowerShell 5.1 下要给 `-bench=.` 加引号，以免参数被拆分。

```powershell
gofmt -l .
go build ./...
go vet ./...
go test -count=1 -cover ./...
gcc --version
$env:CGO_ENABLED = '1'
go test -race -count=1 -cover ./...
go test -race -count=1 -v ./tests/integration/...
go test '-bench=.' -benchmem -benchtime=1s ./internal/circuitbreaker/... ./internal/router/... ./internal/cache/... ./internal/proxy/...
```

使用 GNU Make 也可执行 `make build`、`make worker`、`make test`、`make race`、`make cover`、`make bench` 和 `make lint`。`make build` 向 `bin/` 输出五个命令，`make lint` 另需 golangci-lint v2。修改 [控制协议](api/proto/control/v1/control.proto) 后运行 `make proto`，需安装 protoc、protoc-gen-go 和 protoc-gen-go-grpc。

M3 的内存集成测试会启动回环 gRPC 和 miniredis。真实联调默认跳过，在专用测试库和 Redis 上按下面的命令执行。详细输出见 [M3 验收报告](docs/M3-acceptance.md)。

```powershell
docker compose -f deploy/docker-compose.yml up -d --wait
try {
    $env:FLUXGATE_TEST_REDIS_ADDR = '127.0.0.1:16379'
    $env:FLUXGATE_TEST_PG_DSN = 'postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
    go test -race -count=1 -cover ./...
    go test -race -v -count=1 -run '^(TestM3Docker.*|TestM4DockerChaos|TestM5.*)$' ./tests/integration
    go test -race -v -count=1 -run '^TestPGContract$' ./internal/batch
    go test -count=1 -v -run '^TestFlusherPGAB$' ./bench
} finally {
    docker compose -f deploy/docker-compose.yml down -v
    Remove-Item Env:FLUXGATE_TEST_REDIS_ADDR, Env:FLUXGATE_TEST_PG_DSN
}
```

[集成测试](tests/integration/m1_proxy_test.go) 使用真实回环 HTTP 连接。压测将同时建连数限制为 32，等 1,000 个客户端全部读到首帧、上游同时持有 1,000 条流后，才随机取消。每个用例清理服务和连接池后执行 `goleak.VerifyNone`。

[两项基准](internal/proxy/proxy_bench_test.go) 覆盖客户端到网关、网关到 Mock 的两段回环 HTTP，包含完整响应读取。Mock 关闭人为延迟，SSE 发送 5 个内容分片。结果包含进程内客户端和 Mock 的开销，不能直接推算生产吞吐。M1 原始数据见 [M1 验收报告](docs/M1-acceptance.md)。

[M2 集成测试](tests/integration/m2_resilience_test.go) 覆盖主备切换、熔断和回切、首帧前后故障、延迟反转、100 并发合并、部分与全部取消、Mock 头隔离。每个场景均使用无自定义忽略规则的泄漏检查。完整命令输出、覆盖率、故障注入结果和热路径基准见 [M2 验收报告](docs/M2-acceptance.md)。

[GitHub Actions](.github/workflows/ci.yml) 分为静态检查与全量竞态回归、真实服务集成两个作业。性能复核可直接运行以下命令，完整 pprof 和 PostgreSQL 复现流程见[性能报告](docs/performance-report.md)。

```powershell
docker compose -f deploy/docker-compose.full.yml config
go test -v -count=1 -run '^TestStampedeAB$' ./bench
go test -run '^$' -bench '^BenchmarkProxyAB$' -benchmem -benchtime 1500x -count=3 ./bench
```
