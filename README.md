# FluxGate

FluxGate 是一个用 Go 编写的 OpenAI 兼容网关。M2 在逐帧 SSE、访问日志、停机排空和故障模拟的基础上，支持多上游路由、独立熔断、首帧前故障转移和进程内响应缓存。

## 本地启动

使用 Go 1.27.5 或更高版本。示例只访问本机 Mock，无需模型账户或 API Key。在仓库根目录运行以下命令。

```powershell
go run ./cmd/allinone
```

默认网关监听 `127.0.0.1:8080`，Mock 监听 `127.0.0.1:9090`。启动时会打印实际地址和 curl 示例。另开 PowerShell 窗口执行下面的命令。把 JSON 从标准输入传给 `curl.exe` 可以保留 Windows PowerShell 5.1 中的双引号。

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

## 请求路径

```text
HTTP client → Request ID → Access log → Panic recovery → proxy
                                                          ↓
                                    eligible JSON → L1 cache → HIT
                                                          ↓ MISS + singleflight
                                       SSE / bypass → router → breaker ticket
                                                          ↓
                                              OpenAI client → upstream
                                                          ↓
                                             JSON / SSE Flush → client
```

| 端点 | 行为 |
| --- | --- |
| `POST /v1/chat/completions` | 支持 JSON 和 SSE，保留额外字段。请求体上限为 2 MiB |
| `GET /v1/models` | 返回配置中的模型，去重并按名称排序 |
| `GET /healthz` | 存活时返回 200，排空期间继续提供探针 |
| `GET /readyz` | 正常返回 200，进入排空后返回 503，排空完成后关闭监听 |

- 每个上游有独立的 HTTP 客户端与连接池，支持 HTTP/2。请求只转发请求 ID 和允许的 `X-Mock-*` 头，上游鉴权使用配置中的 `api_key`。将 `proxy.allow_mock_headers` 设为 `false` 可禁止向所有上游转发 Mock 头，`X-Request-ID` 始终保留。
- SSE 每次读取一条 `data:` 记录，编码后立即写出和 Flush。读写缓冲按需从 `sync.Pool` 借用。支持省略 `choices` 的纯 Usage 分片。单行上限为 8 MiB，非流式上游响应上限为 16 MiB。
- 客户端取消时，独占请求立即关闭上游响应体，共享请求等最后一名等待者离开后取消。首帧发送前若无法恢复，返回 OpenAI 风格的 JSON 错误。首帧发送后若上游异常中断，客户端会收到含 `error` 的 SSE 事件，流随即结束，省略 `[DONE]`。客户端应检查结束标记。
- 429、5xx 和网络超时对应 `retryable=true`，400、401、403、404 对应 `false`。只在尚未向客户端提交成功响应且客户端仍在线时重试。
- `log/slog` 记录请求 ID、方法、路径、状态、流式标记、模型、上游、尝试次数 `attempts`、缓存状态 `cache_status`、首帧耗时、总耗时、三项 Token 计数和错误码。`ttft_ms` 从请求进入访问日志中间件计时，到网关收到首个分片为止。无分片时为 0，缺失的 Usage 计数也为 0。

## 配置

参照 [示例配置](configs/gateway.example.yaml) 创建 `configs/gateway.yaml`，该本地文件已加入 Git 忽略列表。`gateway` 用 `-config` 指定文件，环境变量 `FLUXGATE_LISTEN_ADDR`、`FLUXGATE_LOG_LEVEL` 覆盖文件值。启动前会校验字段、监听端口、上游地址、模型及正数超时。时长使用 `5s`、`2m` 等 Go 格式。

- `base_url` 应包含 API 前缀，如 `https://example.com/v1`。适配器追加 `/chat/completions`。
- 同一模型优先使用 `priority` 最小的健康组，同组候选全部不可用或已尝试后才降级。`weight` 须为正整数。
- `timeout` 覆盖一次请求的完整上游生命周期，含读流。`shutdown_drain_timeout` 到期后强制关闭剩余连接。
- `allinone` 将上游限定为内嵌 Mock，清空密钥并使用 `mock-gpt`。可用 `-mock-addr 127.0.0.1:0` 自动分配 Mock 端口。接入真实服务请使用 `gateway`。当前尚未实现入口鉴权，示例默认仅监听本机。

### 路由、故障转移与熔断

M1 YAML 可直接加载。省略的 M2 字段按[示例配置](configs/gateway.example.yaml)补齐，显式设置的 `false` 保留。示例中的 `proxy.allow_mock_headers` 默认为 `true`，接入外部流量时建议关闭。

- `routing.strategy` 默认 `ewma`。成功请求用本次上游总耗时更新延迟，成功的流只取本次上游首帧耗时。第一条样本作为初值，随后取 `0.3 × 本次 + 0.7 × 旧值`。调度权重为 `weight / max(延迟毫秒数, 1)`。未采样和半开节点使用同组可用节点的延迟中位数，缺少样本时使用下限。可调 `ewma_alpha`、`ewma_floor_ms`，或选 `weighted_rr` 直接按配置权重平滑轮询。
- `routing.max_attempts` 默认 2，含第一次请求。每个上游最多尝试一次。流建立失败、首帧前超时、断流或无有效分片都可切换。提交首帧后绝不重试。模型未知时返回 404 `model_not_found`，起始无健康候选时返回 503 `all_upstreams_unavailable`。已有失败请求且没有其他可尝试节点时保留最后一次上游错误。
- `circuit_breaker` 默认开启。每个上游独立统计最近 10 秒的 10 个时间桶。样本达到 10 个且失败率达到 50%，或连续失败 5 次时熔断。默认 15 秒后可半开，最多同时探测 3 次，连续成功 2 次后清空旧统计并关闭熔断，任一探测可重试失败立即重开。不可重试的 4xx 和客户端取消只释放名额。可将 `slow_call_threshold` 从默认 `0s` 改为正时长，超过该时长的成功调用也计入失败统计，客户端仍收到成功响应。

### 缓存与响应头

L1 缓存默认开启，最多 1,024 个响应、32 MiB 的响应体，TTL 为 60 秒。按最近最少使用顺序淘汰，读取时清理过期项，单个响应超过容量时跳过存储。键取模型、消息、温度、最大 Token 数和额外参数的规范 JSON 的 SHA-256，嵌套对象的字段顺序不影响命中。缓存当前只在单个进程内共享，重启后清空。

- 仅非流式请求可缓存。默认需要显式 `temperature: 0` 或请求头 `X-FluxGate-Cache: enable`。设置 `cache.require_zero_temp: false` 可放宽温度条件。`Cache-Control: no-cache` 或 `X-FluxGate-Cache: bypass` 优先跳过读写和合并。
- 同键未命中请求共享一次上游调用，允许首个调用者独立取消。上游错误只传给当批等待者，不写缓存。键不包含请求头，测试故障时可显式绕过缓存。当前没有按租户隔离的缓存空间。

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

## 测试和性能基线

竞态检测需要与 Go 兼容的 C 编译器。Windows 可使用 MinGW-w64 GCC。PowerShell 5.1 下要给 `-bench=.` 加引号，以免参数被拆分。

```powershell
go build ./...
go vet ./...
go test -count=1 -cover ./...
gcc --version
$env:CGO_ENABLED = '1'
go test -race -count=1 -cover ./...
go test -race -count=1 -v ./tests/integration/...
go test '-bench=.' -benchmem -benchtime=1s ./internal/circuitbreaker/... ./internal/router/... ./internal/cache/... ./internal/proxy/...
```

使用 GNU Make 也可执行 `make build`、`make test`、`make race`、`make cover`、`make bench` 和 `make lint`。`make build` 向 `bin/` 输出三个命令，`make lint` 另需 golangci-lint v2。

[集成测试](tests/integration/m1_proxy_test.go) 使用真实回环 HTTP 连接。压测将同时建连数限制为 32，等 1,000 个客户端全部读到首帧、上游同时持有 1,000 条流后，才随机取消。每个用例清理服务和连接池后执行 `goleak.VerifyNone`。

[两项基准](internal/proxy/proxy_bench_test.go) 覆盖客户端到网关、网关到 Mock 的两段回环 HTTP，包含完整响应读取。Mock 关闭人为延迟，SSE 发送 5 个内容分片。结果包含进程内客户端和 Mock 的开销，不能直接推算生产吞吐。M1 原始数据见 [M1 验收报告](docs/M1-acceptance.md)。

[M2 集成测试](tests/integration/m2_resilience_test.go) 覆盖主备切换、熔断和回切、首帧前后故障、延迟反转、100 并发合并、部分与全部取消、Mock 头隔离。每个场景均使用无自定义忽略规则的泄漏检查。完整命令输出、覆盖率、故障注入结果和热路径基准见 [M2 验收报告](docs/M2-acceptance.md)。
