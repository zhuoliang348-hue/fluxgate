# FluxGate M1 验收报告

2026-12-28 在 Windows amd64 本机的 `main` 分支完成验收。Go 1.27.5 和 w64devkit GCC 16.2.0 均从刷新后的 PATH 解析。四项指定命令退出码均为 0，额外执行了带 `-v` 的竞态集成测试，便于复查每项时序和泄漏结果。

## 结果

| 核心包 | 语句覆盖率 | 目标 |
| --- | ---: | ---: |
| `internal/config` | 100.0% | ≥ 80% |
| `internal/adapter/openai` | 96.2% | ≥ 80% |
| `internal/proxy` | 95.7% | ≥ 80% |

- 5 个内容分片、80 ms 间隔的回环测试，首帧在 3.2179 ms 到达，完整流耗时 405.7741 ms。
- 1,000 个客户端全部读到首帧后，上游同时持有 1,000 个请求。客户端在 1 至 100 ms 的随机延迟后取消，上游观察到 1,000 次取消，剩余活跃请求为 0。每个集成用例均在资源清理后执行 `goleak.VerifyNone`，没有额外忽略规则，未检测到 goroutine 泄漏或数据竞争。
- 一次性同时发起 1,000 次 TCP 建连时，Windows 拒绝了部分连接。验收用例将正在建连、等待响应头的数量限制为 32，已建立的流一直保持到 1,000 条同时就绪。用例对同时活跃数量做强断言，覆盖已建立的并发流随机断连，不衡量瞬时建连能力。
- 上游发送 2 帧后强制断开 TCP，客户端收到 SSE 错误且没有成功结束标记。停机用例在 1.0478 ms 后收到 `/readyz` 的 503，健康检查仍为 200，新聊天被拒绝，在途流完整收到 Usage 和结束标记。
- 另用 `make build` 编译并实际启动 `allinone`，检查了就绪探针、模型列表、5 个内容分片、Usage 和 `[DONE]`。验收后已清理本地 `bin/`。`cmd/*` 和 `internal/app` 未单独编写包内单元测试。未使用真实计费模型服务。

## M5 比较基线

基准使用两段真实回环 HTTP，请求包括客户端、网关和 Mock 的处理以及读取完整响应，关闭 Mock 人为延迟。SSE 每次含 5 个内容分片、Usage 和结束标记。以下为一次 `-benchtime=1s` 测量，后续比较应尽量固定硬件、Go 版本和并行度，并重复采样。

| 基准 | 迭代数 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| BenchmarkChatCompletion-16 | 3,538 | 331,053 | 22,621 | 251 |
| BenchmarkChatCompletionSSE-16 | 1,450 | 776,802 | 33,719 | 360 |

## 命令和完整输出

为减少机器内存和 D 盘压力，使用进程级 `GOFLAGS=-p=2` 限制 Go 构建工具并行处理的包数，编译临时目录和缓存均在 C 盘 Temp。未限制最终测试进程的 `GOMAXPROCS`。开头依次为 `go version`、`go env GOPROXY GOTMPDIR GOCACHE GOFLAGS` 和 `gcc --version` 的输出。`>` 为执行命令，`exit=` 为 PowerShell 记录的进程退出码。构建和 vet 成功时没有其他输出。PowerShell 实际使用 `$env:CGO_ENABLED='1'` 和带引号的 `'-bench=.'` 传递参数。

```text
go version go1.27.5 windows/amd64
https://goproxy.cn,direct
%LOCALAPPDATA%\Temp
%LOCALAPPDATA%\Temp\fluxgate-go-build
-p=2
gcc.exe (GCC) 16.2.0
Copyright (C) 2026 Free Software Foundation, Inc.
This is free software; see the source for copying conditions.  There is NO
warranty; not even for MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.

> go build ./...
exit=0
> go vet ./...
exit=0
> CGO_ENABLED=1 go test -race -count=1 -cover ./...
	github.com/fluxgate/fluxgate/cmd/allinone		coverage: 0.0% of statements
	github.com/fluxgate/fluxgate/cmd/gateway		coverage: 0.0% of statements
	github.com/fluxgate/fluxgate/cmd/mockllm		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter	1.790s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter/openai	2.197s	coverage: 96.2% of statements
	github.com/fluxgate/fluxgate/internal/app		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/config	1.803s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/httpapi	1.775s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/mockllm	2.610s	coverage: 95.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/observability	1.923s	coverage: 95.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/proxy	2.555s	coverage: 95.7% of statements
ok  	github.com/fluxgate/fluxgate/tests/integration	3.728s	coverage: [no statements]
exit=0
> go test -bench=. -benchmem -benchtime=1s ./internal/proxy/...
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/proxy
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkChatCompletion-16       	    3538	    331053 ns/op	   22621 B/op	     251 allocs/op
BenchmarkChatCompletionSSE-16    	    1450	    776802 ns/op	   33719 B/op	     360 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/proxy	3.213s
exit=0
> CGO_ENABLED=1 go test -race -count=1 -v ./tests/integration
=== RUN   TestNonStreamingUsage
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestNonStreamingUsage (0.01s)
=== RUN   TestEarlyFlush
    m1_proxy_test.go:145: first=3.2179ms complete=405.7741ms
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestEarlyFlush (0.41s)
=== RUN   TestRetryableStatuses
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestRetryableStatuses (0.01s)
=== RUN   TestUpstreamTCPDrop
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestUpstreamTCPDrop (0.01s)
=== RUN   TestGracefulShutdown
    m1_proxy_test.go:214: readyz returned 503 after 1.0478ms
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestGracefulShutdown (0.41s)
=== RUN   TestConcurrentDisconnect1000
    m1_proxy_test.go:298: simultaneous=1000 upstream cancellations=1000 active=0
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestConcurrentDisconnect1000 (0.49s)
PASS
ok  	github.com/fluxgate/fluxgate/tests/integration	3.603s
exit=0
```

## 新增文件（30 个）

```text
.gitignore
.golangci.yml
Makefile
README.md
cmd/allinone/main.go
cmd/gateway/main.go
cmd/mockllm/main.go
configs/gateway.example.yaml
docs/M1-acceptance.md
go.mod
go.sum
internal/adapter/adapter.go
internal/adapter/adapter_test.go
internal/adapter/openai/client.go
internal/adapter/openai/client_test.go
internal/adapter/openai/stream.go
internal/app/gateway.go
internal/config/config.go
internal/config/config_test.go
internal/httpapi/httpapi.go
internal/httpapi/httpapi_test.go
internal/mockllm/mockllm.go
internal/mockllm/mockllm_test.go
internal/observability/observability.go
internal/observability/observability_test.go
internal/proxy/chat.go
internal/proxy/proxy_bench_test.go
internal/proxy/proxy_test.go
internal/proxy/server.go
tests/integration/m1_proxy_test.go
```
