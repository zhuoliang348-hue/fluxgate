# FluxGate

FluxGate 是一个用 Go 编写的 AI 网关。M1 实现 OpenAI 兼容的聊天转发、逐帧 SSE、访问日志、停机排空和可编程故障模拟。后续里程碑计划加入熔断、故障转移和可靠异步任务调度。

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

也可以在两个终端分别运行独立服务。

```powershell
go run ./cmd/mockllm -addr 127.0.0.1:9090
go run ./cmd/gateway -config configs/gateway.example.yaml
```

## 请求路径

```text
HTTP client → Request ID → Access log → Panic recovery → proxy
                                                          ↓
                                       model → adapter.Provider
                                                          ↓
                                        OpenAI client → upstream
                                                          ↓
                                       StreamReader.Recv → SSE Flush
```

| 端点 | 行为 |
| --- | --- |
| `POST /v1/chat/completions` | 支持 JSON 和 SSE，保留额外字段。请求体上限为 2 MiB |
| `GET /v1/models` | 返回配置中的模型，去重并按名称排序 |
| `GET /healthz` | 存活时返回 200，排空期间继续提供探针 |
| `GET /readyz` | 正常返回 200，进入排空后返回 503，排空完成后关闭监听 |

- 每个上游有独立的 HTTP 客户端与连接池，支持 HTTP/2。请求只转发请求 ID 及下表列出的 Mock 控制头，上游鉴权使用配置中的 `api_key`。
- SSE 每次读取一条 `data:` 记录，编码后立即写出和 Flush。读写缓冲按需从 `sync.Pool` 借用。单行上限为 8 MiB，非流式上游响应上限为 16 MiB。
- 客户端取消后，网关取消上游请求并关闭响应体。遇到错误时，首帧发送前返回 OpenAI 风格的 JSON 错误。首帧发送后客户端会收到含 `error` 的 SSE 事件，流随即结束，省略 `[DONE]`。客户端应检查结束标记。
- 429、5xx 和网络超时对应 `retryable=true`，400、401、403、404 对应 `false`。M1 只提供错误分类，未启用自动重试。
- `log/slog` 记录请求 ID、方法、路径、状态、流式标记、模型、上游、首帧耗时、总耗时、三项 Token 计数和错误码。`ttft_ms` 从请求进入访问日志中间件计时，到网关收到首个分片为止。无分片时为 0，缺失的 Usage 计数也为 0。

## 配置

参照 [示例配置](configs/gateway.example.yaml) 创建 `configs/gateway.yaml`，该本地文件已加入 Git 忽略列表。`gateway` 用 `-config` 指定文件，环境变量 `FLUXGATE_LISTEN_ADDR`、`FLUXGATE_LOG_LEVEL` 覆盖文件值。启动前会校验字段、监听端口、上游地址、模型及正数超时。时长使用 `5s`、`2m` 等 Go 格式。

- `base_url` 应包含 API 前缀，如 `https://example.com/v1`。适配器追加 `/chat/completions`。
- 同一模型配置多个上游时，选择 `priority` 数值最小者，同优先级按文件顺序选择。`weight` 须为正数，保留给后续调度。
- `timeout` 覆盖一次请求的完整上游生命周期，含读流。`shutdown_drain_timeout` 到期后强制关闭剩余连接。
- `allinone` 将上游限定为内嵌 Mock，清空密钥并使用 `mock-gpt`。可用 `-mock-addr 127.0.0.1:0` 自动分配 Mock 端口。接入真实服务请使用 `gateway`。M1 尚未实现入口鉴权，示例默认仅监听本机。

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
go test -race -count=1 -v ./tests/integration
go test '-bench=.' -benchmem -benchtime=1s ./internal/proxy/...
```

使用 GNU Make 也可执行 `make build`、`make test`、`make race`、`make cover`、`make bench` 和 `make lint`。`make build` 向 `bin/` 输出三个命令，`make lint` 另需 golangci-lint v2。

[集成测试](tests/integration/m1_proxy_test.go) 使用真实回环 HTTP 连接。压测将同时建连数限制为 32，等 1,000 个客户端全部读到首帧、上游同时持有 1,000 条流后，才随机取消。每个用例清理服务和连接池后执行 `goleak.VerifyNone`。

[两项基准](internal/proxy/proxy_bench_test.go) 覆盖客户端到网关、网关到 Mock 的两段回环 HTTP，包含完整响应读取。Mock 关闭人为延迟，SSE 发送 5 个内容分片。结果包含进程内客户端和 Mock 的开销，不能直接推算生产吞吐。完整命令输出和 M1 数据见 [验收报告](docs/M1-acceptance.md)。
