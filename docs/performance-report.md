# FluxGate 性能实测与 pprof 分析

2026-12-28 · Windows amd64 · AMD Ryzen 7 5800H · Go 1.27.5 · Docker Engine 29.9.3。所有请求都在本机完成，模型服务为仓库内的 [MockLLM](../internal/mockllm/mockllm.go)。没有调用外部计费模型。测试环境和竞态回归见 [M5 验收记录](M5-acceptance.md)。

| 问题 | Before | After | 实测变化 |
| --- | ---: | ---: | ---: |
| JSON 串行平均耗时（三轮中位数） | 807,374 ns/op | 446,846 ns/op | 降低 44.65% |
| SSE 串行平均耗时（三轮中位数） | 1,483,290 ns/op | 1,016,636 ns/op | 降低 31.46% |
| 100 并发同键冷启动回源 | 100 次 | 1 次 | 减少 99% |
| PostgreSQL 16.16 吞吐，含尾批提交 | 229.989 events/s | 6,813.122 events/s | 达到原来的 29.62 倍 |

## 1. 代理热路径

[BenchmarkProxyAB](../bench/proxy_ab_test.go) 从 HTTP 客户端经真实 Gateway 再到同一个回环 Mock。两组关闭缓存、鉴权、追踪和人为延迟，使用相同路由、请求校验、指标记录、编解码和完整响应检查。SSE 有 5 个内容分片、1 个 Usage 分片及结束标记。每次请求必须收到正确数量的内容与 Usage，流还要以 `[DONE]` 结尾。

- **Before** 每次 RoundTrip 克隆默认 Transport 并关闭 KeepAlive。SSE 每条流创建 8 KiB Reader，每个事件创建独立写缓冲。
- **After** 使用默认生产路径的每上游共享 [Transport](../internal/adapter/openai/client.go)、[读取池](../internal/adapter/openai/stream.go) 和 [事件写入池](../internal/proxy/chat.go)。读写对象在使用结束后归还，容量超过 64 KiB 的事件缓冲不回池。

每个组合固定执行 1,500 次、重复 3 轮。各列独立取三轮中位数，串行等效吞吐按 `1,000,000,000 / ns_per_op` 推算，变化按 `(After / Before − 1) × 100%` 计算。原始 benchmark 输出中的 req/s 由计时器直接换算并按 Go 的默认精度显示。名称后缀 `-16` 是可用逻辑并行度，这里每次只发一个请求。

| 路径 | ns/op | 等效 req/s | B/op | allocs/op | 每轮新上游连接数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| JSON Before | 807,374 | 1,238.58 | 43,570 | 375 | 1,500 |
| JSON After | 446,846 | 2,237.91 | 26,397 | 289 | 1 |
| JSON 变化 | −44.65% | +80.68% | −39.41% | −22.93% | |
| SSE Before | 1,483,290 | 674.18 | 70,059 | 514 | 1,500 |
| SSE After | 1,016,636 | 983.64 | 38,095 | 395 | 171 |
| SSE 变化 | −31.46% | +45.90% | −45.62% | −23.15% | |

`ConnState` 统计的是 Mock 接收的新连接。JSON 调优组三轮各建 1 条。SSE 调优组依次为 192、155、171 条，说明仍有连接重建。收到应用层结束帧与底层 HTTP 响应读到 EOF 属于两个时刻。为了维持取消和首帧后的错误语义，本轮没有添加无界等待尾部数据的逻辑。两项改动一起切换，数据无法区分连接复用和缓冲池的各自贡献。

## 2. 热点防击穿

[TestStampedeAB](../bench/stampede_ab_test.go) 在每组使用空缓存，先让 100 个 goroutine 就绪，再同时放行。Mock 固定等待 30 ms。同一个 JSON 请求经过相同的两段 HTTP，Before 禁用缓存和合并，After 启用 L1 LRU 与取消隔离 SingleFlight，未接 Redis。每个请求从发起到读取完整响应计时，总耗时从放行到全部完成。百分位采用最近秩法，取有序样本的第 `ceil(p × n)` 个。

| 单轮 100 并发 | 总耗时 | P50 | P95 | P99 | Mock 实收 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before | 54.6517 ms | 48.8516 ms | 54.1212 ms | 54.6517 ms | 100 |
| After | 37.2909 ms | 34.0611 ms | 36.7058 ms | 37.2909 ms | 1 |

回源减少 99%，本轮墙钟时间减少 31.77%。上游等待可以并发重叠，不能用回源降幅推断等待时间降幅。首个调用人取消、最后一人取消和计费竞态另由 [M2](M2-acceptance.md)、[M3](M3-acceptance.md) 覆盖。本轮验证单实例的冷启动突发，不涵盖跨进程全局合并或持续负载。

## 3. 真实 PostgreSQL 批量写入

[TestFlusherPGAB](../bench/flusher_pg_test.go) 在轻量 Compose 的 PostgreSQL 16.16 中为两组各创建独立租户，预生成 500 个使用事件。生产者单线程顺序提交。相同 [PGStore](../internal/ledger/postgres.go) 和 SQL 保持约束、索引、去重和驱动一致。Before 每次只向 SendBatch 传一条 INSERT，等该隐式事务结束。After 使用 [Flusher](../internal/ledger/flusher.go)，队列容量 4,096，BatchSize 为 64，定时器为 500 ms。计时从生产者开始提交到全部写完，包含 Shutdown 的尾批排空，随后独立查库断言 500 条。

| 单轮实测 | 数据库行数 | 完成总耗时 | 吞吐 | 客户端 P99 | 客户端返回条件 |
| --- | ---: | ---: | ---: | ---: | --- |
| Before | 500 | 2.174015 s | 229.989 events/s | 8.3485 ms | 单条 SQL 事务确认 |
| After | 500 | 73.3878 ms | 6,813.122 events/s | 1 µs | 有界内存队列接收 |

**1 µs 仅表示入队 P99。** 它包含读时钟开销，不代表数据已经持久化。此负载低于队列容量，没有测量队列满后的背压，也没有验证进程突然退出时内存事件的可靠性。两组可直接比较的是含排空的整体吞吐。初次使用 Windows 上的 Go 单调时钟时，入队 P99 落在同一时钟刻度，显示 0s。为避免误报，改用 [QueryPerformanceCounter](../bench/clock_windows_test.go) 后整组重测。其他系统使用 [Go 单调时钟](../bench/clock_other_test.go)。下方保留了两次输出。

## 4. 火焰图和热点

单独执行两次 `go test`，每组固定 2,000 次 JSON 加 2,000 次 SSE，同时抓取 CPU 和内存剖析。进程含客户端、Gateway、Mock、运行时与采样开销。吞吐表采用未开启剖析的三轮测量。下图由 `go tool pprof -traces -unit=ms` 生成，脚本逐栈合并并校验总采样毫秒数。自下向上读调用栈，每张图按自身 CPU 样本总量归一化，宽度不足 2 像素的层在图上省略。打开 SVG 可悬停查看完整函数名。

| [Before · 6,570 ms](flames/before.svg) | [After · 3,300 ms](flames/after.svg) |
| --- | --- |
| ![Before CPU 调用栈](flames/before.svg) | ![After CPU 调用栈](flames/after.svg) |

- CPU 样本总量从 6.57 s 到 3.30 s。`runtime.cgocall` 的 flat 从 4.27 s 到 1.97 s，栈中可见 Windows 网络调用。多核 CPU 样本之和可以大于墙钟时间。flat 反映函数自身，cum 包含其调用的子函数，不能把多个嵌套函数的 cum 相加。
- `alloc_space` 采样总量从 199.20 MB 到 129.98 MB，按显示值减少 34.75%。Before 的 `bufio.NewReaderSize`、`bufio.NewWriterSize` 分别占 31.19 MB、16.56 MB，After 均未进入前 15。采样分配量与存活堆、RSS 是不同指标。
- After 前列还有 HTTP 头解析、设置和克隆，以及读取完整响应。共享加载可能在原请求结束后继续使用请求头。本轮保留头部副本和完整性校验，没有凭热榜删除这些操作。后续可先单独压测头部筛选，再以取消与计费回归验证语义。

## 5. 复现命令

在仓库根目录运行 PowerShell。测试数据会写入专用测试库，下面的 `down -v` 只适用于可丢弃的测试环境。火焰图使用 Python 3.12 标准库即可生成。测试二进制和原始 profile 放在工作树外。

```powershell
$env:Path = [Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [Environment]::GetEnvironmentVariable('Path','User') + ';' + $env:Path
$work = Join-Path $env:TEMP 'fluxgate-m5-run'
New-Item -ItemType Directory -Force $work | Out-Null
$env:GOCACHE = "$work\cache"
$env:GOTMPDIR = $work
$env:TEMP = $work
$env:TMP = $work
$env:CGO_ENABLED = '1'
$env:GOFLAGS = '-p=3'
go test -run '^TestStampedeAB$' -v -count=1 ./bench
go test -run '^$' -bench '^BenchmarkProxyAB$' -benchmem -benchtime 1500x -count=3 ./bench
foreach ($arm in 'Before','After') {
    go test -run '^$' -bench "^BenchmarkProxyAB$/$arm/" -benchmem -benchtime 2000x -count=1 -cpuprofile "$work/$arm.cpu" -memprofile "$work/$arm.mem" -o "$work/bench.test.exe" ./bench
    foreach ($kind in 'cpu','mem') {
        go tool pprof -top -nodecount=15 "$work/bench.test.exe" "$work/$arm.$kind"
    }
}
python bench/flamegraph.py "$work/Before.cpu" "$work/After.cpu"
docker compose -f deploy/docker-compose.yml up -d --wait
try {
    $env:FLUXGATE_TEST_PG_DSN = 'postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
    $env:FLUXGATE_TEST_REDIS_ADDR = '127.0.0.1:16379'
    go test -count=1 -v -run '^TestFlusherPGAB$' ./bench
} finally {
    docker compose -f deploy/docker-compose.yml down -v
    Remove-Item Env:FLUXGATE_TEST_PG_DSN, Env:FLUXGATE_TEST_REDIS_ADDR
}
```

## 6. 实测输出

下列内容来自最终验收轮次和注明的初次计时诊断，仅统一换行及行尾空格。硬件、操作系统、时钟和数据库状态均会影响复跑数值。

### 代理 A/B

```text
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/bench
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkProxyAB/Before/JSON-16         	    1500	    807374 ns/op	      1500 connections	      1239 req/s	   43542 B/op	     375 allocs/op
BenchmarkProxyAB/Before/JSON-16         	    1500	    777677 ns/op	      1500 connections	      1286 req/s	   44818 B/op	     377 allocs/op
BenchmarkProxyAB/Before/JSON-16         	    1500	    854885 ns/op	      1500 connections	      1170 req/s	   43570 B/op	     375 allocs/op
BenchmarkProxyAB/Before/SSE-16          	    1500	   1479429 ns/op	      1500 connections	       675.9 req/s	   69073 B/op	     512 allocs/op
BenchmarkProxyAB/Before/SSE-16          	    1500	   1504519 ns/op	      1500 connections	       664.7 req/s	   70059 B/op	     514 allocs/op
BenchmarkProxyAB/Before/SSE-16          	    1500	   1483290 ns/op	      1500 connections	       674.2 req/s	   70862 B/op	     515 allocs/op
BenchmarkProxyAB/After/JSON-16          	    1500	    442062 ns/op	         1.000 connections	      2262 req/s	   25491 B/op	     288 allocs/op
BenchmarkProxyAB/After/JSON-16          	    1500	    446846 ns/op	         1.000 connections	      2238 req/s	   26397 B/op	     289 allocs/op
BenchmarkProxyAB/After/JSON-16          	    1500	    453503 ns/op	         1.000 connections	      2205 req/s	   26785 B/op	     289 allocs/op
BenchmarkProxyAB/After/SSE-16           	    1500	   1033272 ns/op	       192.0 connections	       967.8 req/s	   39078 B/op	     398 allocs/op
BenchmarkProxyAB/After/SSE-16           	    1500	   1016636 ns/op	       155.0 connections	       983.6 req/s	   38095 B/op	     395 allocs/op
BenchmarkProxyAB/After/SSE-16           	    1500	    986476 ns/op	       171.0 connections	      1014 req/s	   37019 B/op	     394 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/bench	17.227s
```

### 热点并发

```text
=== RUN   TestStampedeAB
=== RUN   TestStampedeAB/Before
    stampede_ab_test.go:66: Before n=100 elapsed=54.6517ms p50=48.8516ms p95=54.1212ms p99=54.6517ms upstream=100
=== RUN   TestStampedeAB/After
    stampede_ab_test.go:66: After n=100 elapsed=37.2909ms p50=34.0611ms p95=36.7058ms p99=37.2909ms upstream=1
--- PASS: TestStampedeAB (0.11s)
    --- PASS: TestStampedeAB/Before (0.07s)
    --- PASS: TestStampedeAB/After (0.04s)
PASS
ok  	github.com/fluxgate/fluxgate/bench	0.289s
```

### PostgreSQL 高分辨率计时

```text
> go test -count=1 -v -run ^TestFlusherPGAB$ ./bench
=== RUN   TestFlusherPGAB
    flusher_pg_test.go:39: PostgreSQL 16.16
=== RUN   TestFlusherPGAB/Before
    flusher_pg_test.go:81: Before rows=500 elapsed=2.174015s throughput=229.989 events/s client_p99=8.3485ms
=== RUN   TestFlusherPGAB/After
    flusher_pg_test.go:81: After rows=500 elapsed=73.3878ms throughput=6813.122 events/s client_p99=1µs
--- PASS: TestFlusherPGAB (2.49s)
    --- PASS: TestFlusherPGAB/Before (2.19s)
    --- PASS: TestFlusherPGAB/After (0.08s)
PASS
ok  	github.com/fluxgate/fluxgate/bench	2.688s
exit=0
```

### PostgreSQL 初次时钟诊断，不用于主表

```text
> go test -count=1 -v -run ^TestFlusherPGAB$ ./bench
=== RUN   TestFlusherPGAB
    flusher_pg_test.go:39: PostgreSQL 16.16
=== RUN   TestFlusherPGAB/Before
    flusher_pg_test.go:81: Before rows=500 elapsed=2.0644896s throughput=242.191 events/s client_p99=5.994ms
=== RUN   TestFlusherPGAB/After
    flusher_pg_test.go:81: After rows=500 elapsed=72.0301ms throughput=6941.542 events/s client_p99=0s
--- PASS: TestFlusherPGAB (2.36s)
    --- PASS: TestFlusherPGAB/Before (2.08s)
    --- PASS: TestFlusherPGAB/After (0.08s)
PASS
ok  	github.com/fluxgate/fluxgate/bench	2.560s
exit=0
```

### Before · 剖析运行

```text
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/bench
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkProxyAB/Before/JSON-16         	    2000	    810554 ns/op	      2000 connections	      1234 req/s	   40342 B/op	     370 allocs/op
BenchmarkProxyAB/Before/SSE-16          	    2000	   1319604 ns/op	      2000 connections	       757.8 req/s	   61826 B/op	     499 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/bench	4.474s
```

### Before · CPU Top 15

```text
File: bench.test.exe
Build ID: <work-dir>\go-build4118836092\b001\bench.test.exe2026-12-28 21:34:07.0931704 +0800 CST
Type: cpu
Time: 2026-12-28 21:34:07 CST
Duration: 4.27s, Total samples = 6.57s (153.75%)
Showing nodes accounting for 5.05s, 76.86% of 6.57s total
Dropped 340 nodes (cum <= 0.03s)
Showing top 15 nodes out of 206
      flat  flat%   sum%        cum   cum%
     4.27s 64.99% 64.99%      4.31s 65.60%  runtime.cgocall
     0.30s  4.57% 69.56%      0.30s  4.57%  runtime.semawakeup
     0.06s  0.91% 70.47%      0.06s  0.91%  runtime.netpollQueueTimer
     0.06s  0.91% 71.39%      0.06s  0.91%  runtime.sysUnusedOS
     0.05s  0.76% 72.15%      0.11s  1.67%  runtime.netpoll
     0.05s  0.76% 72.91%      0.05s  0.76%  runtime.netpollBreak
     0.04s  0.61% 73.52%      0.04s  0.61%  runtime.nextFreeFast
     0.04s  0.61% 74.12%      0.04s  0.61%  runtime.semasleep
     0.03s  0.46% 74.58%      0.04s  0.61%  fmt.(*pp).printArg
     0.03s  0.46% 75.04%      2.71s 41.25%  internal/poll.(*FD).execIO
     0.03s  0.46% 75.49%      0.09s  1.37%  runtime.scanObject
     0.03s  0.46% 75.95%      0.05s  0.76%  runtime.selectgo
     0.02s   0.3% 76.26%      0.10s  1.52%  encoding/json/v2.makeStructArshaler.func2
     0.02s   0.3% 76.56%      0.06s  0.91%  fmt.(*pp).doPrintf
     0.02s   0.3% 76.86%      0.29s  4.41%  runtime.park_m
```

### Before · alloc_space Top 15

```text
File: bench.test.exe
Build ID: <work-dir>\go-build4118836092\b001\bench.test.exe2026-12-28 21:34:07.0931704 +0800 CST
Type: alloc_space
Time: 2026-12-28 21:34:11 CST
Showing nodes accounting for 120.16MB, 60.32% of 199.20MB total
Dropped 100 nodes (cum <= 1MB)
Showing top 15 nodes out of 212
      flat  flat%   sum%        cum   cum%
   31.19MB 15.66% 15.66%    31.19MB 15.66%  bufio.NewReaderSize (inline)
   16.56MB  8.32% 23.97%    16.56MB  8.32%  bufio.NewWriterSize (inline)
   12.38MB  6.21% 30.19%    12.38MB  6.21%  net/http.init.func2
   10.50MB  5.27% 35.46%       12MB  6.03%  net/textproto.readMIMEHeader
    9.01MB  4.52% 39.98%     9.01MB  4.52%  io.ReadAll
    7.50MB  3.77% 43.75%     7.50MB  3.77%  net/http.Header.Clone
    6.50MB  3.26% 47.01%        7MB  3.52%  net/textproto.MIMEHeader.Set
       4MB  2.01% 49.02%        5MB  2.51%  net/http.NewRequestWithContext
    3.50MB  1.76% 50.78%     3.50MB  1.76%  crypto/tls.(*Config).Clone
    3.50MB  1.76% 52.53%     3.50MB  1.76%  bytes.growSlice
    3.50MB  1.76% 54.29%    40.61MB 20.39%  net/http.(*Transport).dialConn
    3.01MB  1.51% 55.80%     3.01MB  1.51%  sync.(*Pool).pinSlow
       3MB  1.51% 57.31%        3MB  1.51%  net/http.(*Request).WithContext
       3MB  1.51% 58.81%        3MB  1.51%  net/http.setupRewindBody
       3MB  1.51% 60.32%       12MB  6.03%  net/http.ReadResponse
```

### After · 剖析运行

```text
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/bench
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkProxyAB/After/JSON-16         	    2000	    354487 ns/op	         1.000 connections	      2821 req/s	   23965 B/op	     286 allocs/op
BenchmarkProxyAB/After/SSE-16          	    2000	    730482 ns/op	       105.0 connections	      1369 req/s	   32875 B/op	     382 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/bench	2.432s
```

### After · CPU Top 15

```text
File: bench.test.exe
Build ID: <work-dir>\bench.test.exe2026-12-28 21:34:11.6193007 +0800 CST
Type: cpu
Time: 2026-12-28 21:34:15 CST
Duration: 2.18s, Total samples = 3.30s (151.07%)
Showing nodes accounting for 2.49s, 75.45% of 3.30s total
Dropped 191 nodes (cum <= 0.02s)
Showing top 15 nodes out of 209
      flat  flat%   sum%        cum   cum%
     1.97s 59.70% 59.70%      1.97s 59.70%  runtime.cgocall
     0.18s  5.45% 65.15%      0.18s  5.45%  runtime.semawakeup
     0.06s  1.82% 66.97%      0.06s  1.82%  runtime.netpollQueueTimer
     0.05s  1.52% 68.48%      0.11s  3.33%  runtime.netpoll
     0.03s  0.91% 69.39%      0.03s  0.91%  runtime.preemptM
     0.03s  0.91% 70.30%      0.03s  0.91%  runtime.semasleep
     0.02s  0.61% 70.91%      0.02s  0.61%  encoding/json/jsontext.(*objectNamespace).insert
     0.02s  0.61% 71.52%      0.02s  0.61%  github.com/fluxgate/fluxgate/internal/observability.Upstream
     0.02s  0.61% 72.12%      0.03s  0.91%  runtime.mapaccess2_faststr
     0.02s  0.61% 72.73%      0.02s  0.61%  runtime.nextFreeFast
     0.02s  0.61% 73.33%      0.02s  0.61%  runtime.pMask.read
     0.02s  0.61% 73.94%      0.02s  0.61%  runtime.scanObjectsSmall
     0.02s  0.61% 74.55%      0.03s  0.91%  slices.insertionSortCmpFunc[go.shape.struct { net/http.key string; net/http.values []string }] (inline)
     0.02s  0.61% 75.15%      0.02s  0.61%  time.nextStdChunk
     0.01s   0.3% 75.45%      1.78s 53.94%  bufio.(*Writer).Flush
```

### After · alloc_space Top 15

```text
File: bench.test.exe
Build ID: <work-dir>\bench.test.exe2026-12-28 21:34:11.6193007 +0800 CST
Type: alloc_space
Time: 2026-12-28 21:34:17 CST
Showing nodes accounting for 81.73MB, 62.88% of 129.98MB total
Dropped 82 nodes (cum <= 0.65MB)
Showing top 15 nodes out of 137
      flat  flat%   sum%        cum   cum%
   10.50MB  8.08%  8.08%       11MB  8.47%  net/textproto.MIMEHeader.Set (inline)
    9.50MB  7.31% 15.39%     9.50MB  7.31%  net/textproto.readMIMEHeader
    8.50MB  6.54% 21.93%     8.50MB  6.54%  net/http.Header.Clone
    8.01MB  6.16% 28.09%     8.01MB  6.16%  io.ReadAll
    6.71MB  5.16% 33.25%     6.71MB  5.16%  net/http.init.func2
    5.50MB  4.23% 37.48%        8MB  6.16%  net/http.(*persistConn).roundTrip
       5MB  3.85% 41.33%       14MB 10.77%  net/http.(*conn).readRequest
    4.50MB  3.46% 44.79%        7MB  5.39%  context.withCancel (inline)
       4MB  3.08% 47.87%        6MB  4.62%  net/http.NewRequestWithContext
       4MB  3.08% 50.95%        4MB  3.08%  net/http.setupRewindBody
    3.50MB  2.69% 53.64%     5.50MB  4.23%  net/http.(*Transport).getConn
    3.01MB  2.31% 55.96%     3.01MB  2.31%  sync.(*Pool).pinSlow
       3MB  2.31% 58.26%        3MB  2.31%  net/http.(*Request).WithContext
       3MB  2.31% 60.57%        3MB  2.31%  reflect.unsafe_New
       3MB  2.31% 62.88%    10.50MB  8.08%  net/http.(*persistConn).readLoop
```
