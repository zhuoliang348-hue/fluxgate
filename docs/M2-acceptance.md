# FluxGate M2 高可用治理内核验收报告

2026-12-28 在 Windows amd64 仓库根目录完成开发自测。分支为 `main`，基线为 `fbed269`。五项指定命令退出码均为 0。所有 14 个含生产代码的包达到覆盖率要求。详细集成测试共记录 24 次 `goleak.VerifyNone(t)` 通过，无自定义忽略规则，未报告数据竞争。

## 测试证据

| 验收项 | 本次结果 |
| --- | --- |
| M1 回归 | 并发流同时达到 1,000 条，上游观察到 1,000 次取消，剩余活跃数 0。首帧 3.898 ms，整流 408.8096 ms。排空开始后 1.5999 ms 观察到就绪探针 503，在途流完整结束 |
| 首帧前切换 | JSON、SSE 分别注入 500 与 429，四种组合都返回 200、`backup`、2 次尝试。上游先发 200 后直接结束、空流直接发送 `[DONE]`、首帧无效及首帧前超时也验证了切换 |
| 熔断及回切 | 注入时钟推进到 1 秒超时之后。连续 2 次失败后 5 次绕开主节点，同时阻塞 2 个探测时 8 个额外请求全部交给备用节点。两次探测成功后主节点又能承受一次孤立故障并接收后续流量 |
| 客户端错误 | 400、401、403、404 各覆盖 JSON 与 SSE 并重复 3 次，24 次均只访问主节点一次，备用节点收到 0 请求 |
| 全熔断 | JSON 与 SSE 都返回 503 `all_upstreams_unavailable`，尝试次数为 0，两个上游请求计数均未增加 |
| 首帧后断流 | 2 个内容帧后 TCP 强断，客户端收到流内错误，无 `[DONE]`。本次未访问备用节点，下一次请求绕开已熔断主节点 |
| EWMA 反转 | 同优先级、同权重。A/B 延迟 5/120 ms 时分配 47/3，反转后的 20 次过渡请求为 6/14，后 50 次为 3/47。两轮快节点各占 94% |
| 同键合并与缓存 | 阻塞上游直至 100 个客户端均加入，释放后 100 个全部成功，上游实际收到 1 次，后续命中 `HIT` 且尝试数 0 |
| 取消隔离 | 20 个等待者中取消含发起者在内的 5 个。全部在上游放行前返回取消，剩余 15 个全部成功，仅 1 次回源。单独验证最后一人离开会取消上游，原键可重新加载，熔断器仍关闭 |
| Mock 请求头 | 关闭透传后，主备都未收到 `X-Mock-Status: 500` 或测试扩展头，均收到相同请求 ID |

[集成测试](../tests/integration/m2_resilience_test.go) 使用真实回环 HTTP。并发用例以实际等待者数量和上游放行信号同步。日志中的 `0s` 表示两次本机时钟读数相同，取消隔离的依据为上游仍被阻塞时客户端已经退出。所有测试都使用本机 Mock，未访问外部计费服务。

补充单元测试覆盖了桶滚动和长时间跳跃、过期凭证、重复结算、慢调用阈值、半开忽略和取消、平滑加权顺序、跨模型分配、重试次数上限、TTL 与条数和字节双限制、嵌套对象键顺序、大整数精度、错误不入缓存、旧请求延迟返回、响应头与日志一致性以及仅含 Usage 的 SSE。M1 单上游测试显式限定单台 Mock，原有优先级断言改为获取真实 Lease 并结算，所有原用例保留。

## 覆盖率

| 包 | 语句覆盖率 | 门槛 |
| --- | ---: | ---: |
| `cmd/allinone` | 100.0% | ≥ 90% |
| `cmd/gateway` | 100.0% | ≥ 90% |
| `cmd/mockllm` | 95.2% | ≥ 90% |
| `internal/adapter` | 100.0% | ≥ 90% |
| `internal/adapter/openai` | 96.3% | ≥ 90% |
| `internal/app` | 92.5% | ≥ 90% |
| `internal/cache` | 97.6% | ≥ 85% |
| `internal/circuitbreaker` | 100.0% | ≥ 85% |
| `internal/config` | 100.0% | ≥ 90% |
| `internal/httpapi` | 100.0% | ≥ 90% |
| `internal/mockllm` | 95.3% | ≥ 90% |
| `internal/observability` | 95.6% | ≥ 90% |
| `internal/proxy` | 95.9% | ≥ 85% |
| `internal/router` | 98.1% | ≥ 85% |

`tests/integration` 仅包含测试文件，Go 显示 `[no statements]`。命令入口的包内测试通过 `-help` 执行入口，另由 `internal/app` 验证启动、绑定错误和排空。覆盖率衡量语句执行情况，未覆盖每一种操作系统信号或外部模型行为。

## 性能基线

| 基准 | 迭代数 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| `AllowFinish` | 14996700 | 84.15 | 64 | 1 |
| `SelectFinish/ewma` | 5221538 | 197.1 | 112 | 2 |
| `SelectFinish/weighted_rr` | 7302716 | 161.6 | 112 | 2 |
| `LRUHit` | 4653687 | 291.9 | 1024 | 1 |
| `Key` | 388886 | 3122 | 417 | 5 |
| `Flight` | 793366 | 1479 | 400 | 6 |
| `ChatCompletion` | 3490 | 355670 | 23614 | 278 |
| `ChatCompletionSSE` | 1452 | 757762 | 33585 | 381 |

熔断器测量许可与成功结算，路由器测量双候选选择与成功结算。LRU 命中包含复制 1 KiB 返回值，Flight 测量单等待者的创建与结算。代理沿用 M1 两段回环 HTTP 基准，普通请求未指定温度，SSE 含 5 个内容分片，两者均绕过缓存。与 [M1 单次记录](M1-acceptance.md) 的 331053 和 776802 ns/op 相比，本轮普通请求耗时高约 7.4%，SSE 低约 2.5%，分配次数分别增加 27 和 21。单次 1 秒样本受本机调度影响，不能据此判断稳定性能变化或线上吞吐。

## 命令与完整输出

使用 Go 1.27.5、w64devkit GCC 16.2.0 和 PowerShell。每条 Go 或 GCC 命令前都设置以下进程环境，未指定额外的 `GOFLAGS`。

```powershell
$env:Path = [Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [Environment]::GetEnvironmentVariable('Path','User')
$env:GOTMPDIR = "$env:LOCALAPPDATA\Temp"
$env:GOCACHE = "$env:LOCALAPPDATA\Temp\fluxgate-go-build"
$env:CGO_ENABLED = '1'
```

下方 `>` 标记实际命令，`exit=` 为进程退出码。构建和 vet 成功时无额外输出。保留全部输出行，统一换行并去除行尾空格。

```text
> go build ./...
exit=0
> go vet ./...
exit=0
> go test -race -count=1 -cover ./...
ok  	github.com/fluxgate/fluxgate/cmd/allinone	3.098s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/gateway	3.055s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/mockllm	2.537s	coverage: 95.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter	1.705s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter/openai	2.515s	coverage: 96.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/app	3.009s	coverage: 92.5% of statements
ok  	github.com/fluxgate/fluxgate/internal/cache	1.817s	coverage: 97.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/circuitbreaker	1.681s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/config	2.038s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/httpapi	1.752s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/mockllm	2.501s	coverage: 95.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/observability	2.014s	coverage: 95.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/proxy	3.165s	coverage: 95.9% of statements
ok  	github.com/fluxgate/fluxgate/internal/router	1.790s	coverage: 98.1% of statements
ok  	github.com/fluxgate/fluxgate/tests/integration	7.201s	coverage: [no statements]
exit=0
> go test -race -count=1 -v ./tests/integration/...
=== RUN   TestNonStreamingUsage
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestNonStreamingUsage (0.02s)
=== RUN   TestEarlyFlush
    m1_proxy_test.go:146: first=3.898ms complete=408.8096ms
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestEarlyFlush (0.41s)
=== RUN   TestRetryableStatuses
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestRetryableStatuses (0.03s)
=== RUN   TestUpstreamTCPDrop
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestUpstreamTCPDrop (0.02s)
=== RUN   TestGracefulShutdown
    m1_proxy_test.go:215: readyz returned 503 after 1.5999ms
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestGracefulShutdown (0.42s)
=== RUN   TestConcurrentDisconnect1000
    m1_proxy_test.go:299: simultaneous=1000 upstream cancellations=1000 active=0
    m1_proxy_test.go:44: goleak: no unexpected goroutines
--- PASS: TestConcurrentDisconnect1000 (0.99s)
=== RUN   TestM2Failover
=== RUN   TestM2Failover/json-500
    m2_resilience_test.go:122: injected=500 HTTP=200 upstream=backup attempts=2
    m2_resilience_test.go:52: goleak: no unexpected goroutines
=== RUN   TestM2Failover/sse-500
    m2_resilience_test.go:122: injected=500 HTTP=200 upstream=backup attempts=2
    m2_resilience_test.go:52: goleak: no unexpected goroutines
=== RUN   TestM2Failover/json-429
    m2_resilience_test.go:122: injected=429 HTTP=200 upstream=backup attempts=2
    m2_resilience_test.go:52: goleak: no unexpected goroutines
=== RUN   TestM2Failover/sse-429
    m2_resilience_test.go:122: injected=429 HTTP=200 upstream=backup attempts=2
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2Failover (0.04s)
    --- PASS: TestM2Failover/json-500 (0.01s)
    --- PASS: TestM2Failover/sse-500 (0.01s)
    --- PASS: TestM2Failover/json-429 (0.01s)
    --- PASS: TestM2Failover/sse-429 (0.01s)
=== RUN   TestM2FirstFrameFailover
=== RUN   TestM2FirstFrameFailover/bytes-0
    m2_resilience_test.go:52: goleak: no unexpected goroutines
=== RUN   TestM2FirstFrameFailover/bytes-14
    m2_resilience_test.go:52: goleak: no unexpected goroutines
=== RUN   TestM2FirstFrameFailover/bytes-10
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2FirstFrameFailover (0.03s)
    --- PASS: TestM2FirstFrameFailover/bytes-0 (0.01s)
    --- PASS: TestM2FirstFrameFailover/bytes-14 (0.01s)
    --- PASS: TestM2FirstFrameFailover/bytes-10 (0.01s)
=== RUN   TestM2OpenHalfOpenRecovery
    m2_resilience_test.go:216: 2 failures opened primary, 5 bypasses, 2 probes in flight, 8 overflow requests routed to backup, primary closed and reused
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2OpenHalfOpenRecovery (0.03s)
=== RUN   TestM2ClientErrors
    m2_resilience_test.go:239: 24 non-retryable client errors, no retry or trip
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2ClientErrors (0.04s)
=== RUN   TestM2AllOpen
    m2_resilience_test.go:258: HTTP 503 all_upstreams_unavailable, 0 additional upstream requests
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2AllOpen (0.01s)
=== RUN   TestM2CommittedDrop
    m2_resilience_test.go:270: 2 deltas then in-band error, no DONE or retry, next request avoided primary
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2CommittedDrop (0.01s)
=== RUN   TestM2EWMALatencyReversal
    m2_resilience_test.go:293: A/B 5/120ms: 47/3, transition: 6/14, 120/5ms: 3/47
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2EWMALatencyReversal (2.23s)
=== RUN   TestM2NoMockHeaders
    m2_resilience_test.go:316: both upstreams received the request ID and no mock headers
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2NoMockHeaders (0.01s)
=== RUN   TestM2SingleFlight100
    m2_resilience_test.go:403: concurrent=100 canceled=0 cancellation barrier=0s successes=100 upstream=1 follow-up=HIT attempts=0
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2SingleFlight100 (0.05s)
=== RUN   TestM2SingleFlightCancel5Of20
    m2_resilience_test.go:403: concurrent=20 canceled=5 cancellation barrier=0s successes=15 upstream=1 follow-up=HIT attempts=0
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2SingleFlightCancel5Of20 (0.02s)
=== RUN   TestM2TimeoutBeforeCommit
=== RUN   TestM2TimeoutBeforeCommit/bytes-67
    m2_resilience_test.go:52: goleak: no unexpected goroutines
=== RUN   TestM2TimeoutBeforeCommit/bytes-121
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2TimeoutBeforeCommit (0.18s)
    --- PASS: TestM2TimeoutBeforeCommit/bytes-67 (0.09s)
    --- PASS: TestM2TimeoutBeforeCommit/bytes-121 (0.09s)
=== RUN   TestM2LastWaiterDisconnect
    m2_resilience_test.go:475: last waiter canceled the upstream, same key loaded afresh, breaker stayed closed
    m2_resilience_test.go:52: goleak: no unexpected goroutines
--- PASS: TestM2LastWaiterDisconnect (0.01s)
PASS
ok  	github.com/fluxgate/fluxgate/tests/integration	6.940s
exit=0
> go test '-bench=.' -benchmem -benchtime=1s ./internal/circuitbreaker/... ./internal/router/... ./internal/cache/... ./internal/proxy/...
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/circuitbreaker
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkAllowFinish-16    	14996700	        84.15 ns/op	      64 B/op	       1 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/circuitbreaker	1.664s
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/router
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkSelectFinish/ewma-16         	 5221538	       197.1 ns/op	     112 B/op	       2 allocs/op
BenchmarkSelectFinish/weighted_rr-16  	 7302716	       161.6 ns/op	     112 B/op	       2 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/router	2.735s
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/cache
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkLRUHit-16    	 4653687	       291.9 ns/op	    1024 B/op	       1 allocs/op
BenchmarkKey-16       	  388886	      3122 ns/op	     417 B/op	       5 allocs/op
BenchmarkFlight-16    	  793366	      1479 ns/op	     400 B/op	       6 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/cache	4.056s
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/proxy
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkChatCompletion-16       	    3490	    355670 ns/op	   23614 B/op	     278 allocs/op
BenchmarkChatCompletionSSE-16    	    1452	    757762 ns/op	   33585 B/op	     381 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/proxy	3.016s
exit=0
```

## 独立启动验证

另用 `go run ./cmd/allinone -mock-addr 127.0.0.1:0`，通过 `FLUXGATE_LISTEN_ADDR` 让网关监听 `127.0.0.1:53359`，内嵌 Mock 监听 `127.0.0.1:64502`。就绪探针返回 200，模型列表含 `mock-gpt`。两次相同零温度请求依次为 `MISS / 1 / local-mock`、`HIT / 0 / cache`，返回的 JSON 正文相同。SSE 为 `BYPASS / 1 / local-mock`，含 5 个内容分片、Usage 和 `[DONE]`。终端输入 Ctrl+C 后该实例仍在运行，按 PID 与可执行路径确认后终止了此次演示进程，并确认两个监听端口均已释放。停机排空由 `TestGracefulShutdown` 和 `TestAllInOne` 验证，手工启动没有验证 Windows 控制台信号传递。

## 相对 M1 的文件清单

新增 15 个文件，修改 17 个文件。A 表示新增，M 表示修改。未增加第三方依赖。

```text
M	Makefile
M	README.md
M	cmd/allinone/main.go
A	cmd/allinone/main_test.go
M	cmd/gateway/main.go
A	cmd/gateway/main_test.go
M	cmd/mockllm/main.go
A	cmd/mockllm/main_test.go
M	configs/gateway.example.yaml
A	docs/M2-acceptance.md
M	internal/adapter/openai/client.go
M	internal/adapter/openai/client_test.go
M	internal/adapter/openai/stream.go
M	internal/app/gateway.go
A	internal/app/gateway_test.go
A	internal/cache/cache.go
A	internal/cache/cache_test.go
A	internal/cache/lru.go
A	internal/cache/singleflight.go
A	internal/circuitbreaker/breaker.go
A	internal/circuitbreaker/breaker_test.go
M	internal/config/config.go
M	internal/config/config_test.go
M	internal/observability/observability.go
M	internal/proxy/chat.go
M	internal/proxy/proxy_test.go
A	internal/proxy/resilience_test.go
M	internal/proxy/server.go
A	internal/router/router.go
A	internal/router/router_test.go
M	tests/integration/m1_proxy_test.go
A	tests/integration/m2_resilience_test.go
```
