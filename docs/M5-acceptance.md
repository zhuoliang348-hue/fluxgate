# FluxGate M5 验收记录

2026-12-28，Windows amd64，工作目录 `<repo-root>`，分支 `main`，基线 `84042e6`。本文记录本机命令和可复核结果。[性能报告](performance-report.md) 包含全部 A/B 数据、剖析命令、四组 pprof Top 15 和两张 CPU 火焰图。

## 门禁结果

| 项目 | 结果 |
| --- | --- |
| 格式、构建、静态检查 | `gofmt -l .` 无输出，`go build ./...`、`go vet ./...` 返回 0，`go mod verify` 通过，`go mod tidy -diff` 无差异 |
| 不设置 Redis / PG 测试变量 | 全量 `-race -count=1 -cover` 通过，`internal/observability` 97.1% |
| Redis 7.4.12 + PostgreSQL 16.16 | 全量 `-race -count=1 -cover` 通过，`internal/observability` 97.1%。另跑带详细日志的 M3 Docker、M4 强杀接管及全部 M5 集成测试 |
| 生命周期 | M5 覆盖独立注册表、队列故障、回环 pprof、OTLP HTTP 本地接收、进程排空、Worker 消费及 gRPC 优雅关闭。使用 `goleak.VerifyNone(t)`，未添加豁免。M5 集成和配置又连续复跑 3 次 |
| 部署 | `docker compose -f deploy/docker-compose.full.yml config` 返回 0，服务数 8。验证仪表盘 JSON、9 个面板的唯一 ID 和数据源 UID、供给路径、两个抓取目标和 CI YAML。轻量 Compose 保持原样 |
| Linux 冒烟 | 四个 CGO 关闭的 linux/amd64 二进制均为 ELF64，未发现 INTERP 或 DYNAMIC 段。用本机缓存的 Alpine 系镜像挂载二进制，以 UID 10001 联调四个程序和两个存储服务，验证聊天、批次及指标 |
| 清理 | 轻量 Compose 和临时冒烟项目均执行 `down -v`，无遗留 FluxGate 容器、网络及卷 |

**验证范围。** 完整 Compose 的镜像检查遇到 Docker Hub EOF，单独请求清单时也遇到 TLS 超时。未完成 Dockerfile 端到端构建，Prometheus 与 Grafana 未实机启动，未验证面板渲染及在线 PromQL。六服务联调使用本地静态构建配合临时 Compose 覆盖，详见文末。GitHub Actions 已写入仓库，尚无远端运行结果。OTLP 出口通过回环接收器验证，未接外部 Collector。

## 核心断言

- [指标](../internal/observability/metrics.go) 使用实例独立的 `prometheus.NewRegistry` 和 `promhttp.HandlerFor`。HTTP 标签仅使用路由模板和有限模型集合。测试在开启鉴权后匿名抓取，核实一次 MISS、一次 HIT、四次 BYPASS、SSE 首帧计数、6 个输入与 3 个输出 Token、12 微美元扣款、rpm/tpm/redis 三类拒绝。回源者计量，缓存与合并跟随者不会重复增加 Token。
- 熔断 GaugeFunc 从 Snapshot 实时读取，集成测试触发关闭 0 到打开 2，包内注入时钟验证半开 1。Redis 抓取时调用 Stats，测试构造高、普通、低、延迟、处理中和死信各一个。查询出错时省略深度并输出采集失败信号。
- [追踪](../internal/observability/tracing.go) 对缓存未命中、SSE、500 退款分别从远端父节点开始核对 10 个 Span。Gateway、上游各一个，验钥客户端和服务端两个，预扣及结算或退款各含客户端、服务端、账本三个。检查响应、结构化访问日志和 Mock 实收的 W3C 请求头，追踪 ID 和父 SpanID 均需匹配。Worker 单独核对消费与上游的父子关系。队列未保存提交端 traceparent。
- [pprof](../internal/observability/pprof.go) 默认关闭，配置仅接受 127.0.0.1、::1、localhost。localhost 直接绑定 127.0.0.1。测试验证匿名主端口无法访问调试页面，独立监听可访问，关停后连接失败。配置测试同时验证移除新节后旧 YAML 可加载。
- [Docker 回归](../tests/integration/m4_docker_chaos_test.go) 中，Worker 1 在 SQL 预扣 7 微美元后被强杀，809 ms 后观察到接管。令牌从 9 变为 14，阻塞子项执行两次、仅结算一次。最终 2 笔结算、1 笔退款、0 笔悬挂预扣，99,986 加 14 等于初始余额 100,000。两个 Worker 的非零进程退出码由测试主动 Kill 产生。

## 性能摘要

| 场景 | Before | After |
| --- | ---: | ---: |
| JSON 三轮中位数 | 807,374 ns/op，43,570 B/op，375 allocs/op | 446,846 ns/op，26,397 B/op，289 allocs/op |
| 5 分片 SSE 三轮中位数 | 1,483,290 ns/op，70,059 B/op，514 allocs/op | 1,016,636 ns/op，38,095 B/op，395 allocs/op |
| 100 并发冷启动 | 100 次回源，P99 54.6517 ms | 1 次回源，P99 37.2909 ms |
| 500 条真实库事件 | 229.989 events/s，确认 P99 8.3485 ms | 6,813.122 events/s，入队 P99 1 µs |
| 固定工作量 pprof | CPU 样本 6.57 s，分配采样 199.20 MB | CPU 样本 3.30 s，分配采样 129.98 MB |

异步入队只确认内存队列已接收，吞吐计时则包括队尾排空。性能测试使用关闭竞态检测的独立轮次。查看 [CPU 火焰图 Before](flames/before.svg)、[After](flames/after.svg) 及 [Top 15 全文](performance-report.md#6-实测输出)。

## 本机复现

在仓库根目录打开新的 PowerShell。机器的 C 盘可用空间有限，最终两轮使用独立的临时缓存目录。`-p=3` 只限制 Go 命令并行处理的包数。真实测试会创建租户、批次及任务，使用专用的轻量测试编排。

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
Remove-Item Env:FLUXGATE_TEST_PG_DSN, Env:FLUXGATE_TEST_REDIS_ADDR -ErrorAction SilentlyContinue
go version
go env GOCACHE GOTMPDIR GOFLAGS CGO_ENABLED
gcc --version
go mod verify
go mod tidy -diff
gofmt -l .
go build ./...
go vet ./...
go test -race -count=1 -cover ./...
docker compose -f deploy/docker-compose.full.yml config
docker compose -f deploy/docker-compose.yml up -d --wait
try {
    $env:FLUXGATE_TEST_REDIS_ADDR = '127.0.0.1:16379'
    $env:FLUXGATE_TEST_PG_DSN = 'postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
    docker compose -f deploy/docker-compose.yml exec -T redis redis-server --version
    docker compose -f deploy/docker-compose.yml exec -T postgres postgres --version
    go test -count=1 -v -run '^TestFlusherPGAB$' ./bench
    go test -race -count=1 -cover ./...
    go test -race -count=1 -v -run '^(TestM3Docker.*|TestM4DockerChaos|TestM5.*)$' ./tests/integration
} finally {
    docker compose -f deploy/docker-compose.yml down -v
    docker compose -f deploy/docker-compose.yml ps -a
    Remove-Item Env:FLUXGATE_TEST_PG_DSN, Env:FLUXGATE_TEST_REDIS_ADDR
}
go test -race -count=3 -run '^TestM5' ./tests/integration ./internal/config
```

[压测复现命令](performance-report.md#5-复现命令)单列非竞态运行及剖析步骤。下文统一换行、去除行尾空白。命令记录中的 `>` 为命令前缀，PowerShell 实际执行正则时使用上方引号形式。

## 命令与输出

### 无外部测试库

```text
> go version
go version go1.27.5 windows/amd64
exit=0
> go env GOCACHE GOTMPDIR GOFLAGS CGO_ENABLED
<work-dir>\cache
<work-dir>
-p=3
1
exit=0
> gcc --version
gcc (GCC) 16.2.0
Copyright (C) 2026 Free Software Foundation, Inc.
This is free software; see the source for copying conditions.  There is NO
warranty; not even for MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
exit=0
> docker version --format {{.Server.Version}}
29.9.3
exit=0
> docker compose version
Docker Compose version v5.7.0
exit=0
> gofmt -l .
exit=0
> go build ./...
exit=0
> go vet ./...
exit=0
> go test -race -count=1 -cover ./...
	github.com/fluxgate/fluxgate/api/proto/control/v1		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/bench	3.463s	coverage: [no statements]
ok  	github.com/fluxgate/fluxgate/cmd/allinone	3.520s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/control	3.600s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/gateway	3.505s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/mockllm	3.520s	coverage: 95.2% of statements
ok  	github.com/fluxgate/fluxgate/cmd/worker	3.514s	coverage: 55.8% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter	1.481s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter/openai	2.791s	coverage: 95.8% of statements
ok  	github.com/fluxgate/fluxgate/internal/app	3.715s	coverage: 70.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/auth	2.015s	coverage: 95.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/batch	1.871s	coverage: 92.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/cache	1.916s	coverage: 96.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/circuitbreaker	1.321s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/config	2.760s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/control	2.654s	coverage: 97.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/httpapi	2.011s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/ledger	3.290s	coverage: 91.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/mockllm	1.776s	coverage: 95.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/observability	3.585s	coverage: 97.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/proxy	3.918s	coverage: 86.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/queue	1.944s	coverage: 96.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/ratelimit	2.513s	coverage: 98.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/router	3.564s	coverage: 96.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/webhook	2.195s	coverage: 86.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/worker	3.633s	coverage: 88.6% of statements
	github.com/fluxgate/fluxgate/migrations		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/tests/integration	8.851s	coverage: [no statements]
exit=0
> go mod verify
all modules verified
exit=0
> go mod tidy -diff
exit=0
```

### 真实 Docker 全量回归、专项断言及清理

```text
> docker compose -f deploy/docker-compose.yml up -d --wait
 Network fluxgate-m3_default Creating
 Network fluxgate-m3_default Creating
 Network fluxgate-m3_default Created
 Network fluxgate-m3_default Created
 Container fluxgate-m3-redis-1 Creating
 Container fluxgate-m3-postgres-1 Creating
 Container fluxgate-m3-postgres-1 Created
 Container fluxgate-m3-redis-1 Created
 Container fluxgate-m3-redis-1 Starting
 Container fluxgate-m3-postgres-1 Starting
 Container fluxgate-m3-redis-1 Started
 Container fluxgate-m3-postgres-1 Started
 Container fluxgate-m3-postgres-1 Waiting
 Container fluxgate-m3-redis-1 Waiting
 Container fluxgate-m3-postgres-1 Healthy
 Container fluxgate-m3-redis-1 Healthy
exit=0
> docker compose -f deploy/docker-compose.yml exec -T redis redis-server --version
Redis server v=7.4.12 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=97c9b7ac751c8f00
exit=0
> docker compose -f deploy/docker-compose.yml exec -T postgres postgres --version
postgres (PostgreSQL) 16.16
exit=0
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
> go test -race -count=1 -cover ./...
	github.com/fluxgate/fluxgate/api/proto/control/v1		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/bench	5.875s	coverage: [no statements]
ok  	github.com/fluxgate/fluxgate/cmd/allinone	3.371s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/control	3.485s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/gateway	3.488s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/mockllm	3.586s	coverage: 95.2% of statements
ok  	github.com/fluxgate/fluxgate/cmd/worker	3.406s	coverage: 55.8% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter	1.808s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter/openai	3.908s	coverage: 95.8% of statements
ok  	github.com/fluxgate/fluxgate/internal/app	3.638s	coverage: 70.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/auth	3.083s	coverage: 95.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/batch	3.362s	coverage: 97.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/cache	2.640s	coverage: 96.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/circuitbreaker	1.678s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/config	3.910s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/control	3.710s	coverage: 97.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/httpapi	1.434s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/ledger	2.869s	coverage: 91.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/mockllm	2.285s	coverage: 95.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/observability	3.729s	coverage: 97.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/proxy	4.064s	coverage: 86.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/queue	2.718s	coverage: 96.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/ratelimit	2.607s	coverage: 98.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/router	3.579s	coverage: 96.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/webhook	3.618s	coverage: 86.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/worker	3.621s	coverage: 88.6% of statements
	github.com/fluxgate/fluxgate/migrations		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/tests/integration	18.956s	coverage: [no statements]
exit=0
> go test -race -count=1 -v -run ^(TestM3Docker.*|TestM4DockerChaos|TestM5.*)$ ./tests/integration
=== RUN   TestM3DockerPostgres
    m3_docker_real_test.go:61: PostgreSQL 16.16 Migrate twice OK
    m3_control_ledger_test.go:465: 100 concurrent reservations: 10 paid, 90 insufficient, balance=0 reserved=0 settled=100 difference=0; idempotent reserve/settle/refund and batches (2 then 0 inserts)
    m3_docker_real_test.go:87: estimate=10 metered=25 collectible=15 extra=5 balance=0, both negative CHECKs rejected
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3DockerPostgres (0.49s)
=== RUN   TestM3DockerRedis
    m3_docker_real_test.go:92: redis_version:7.4.12
    m3_docker_real_test.go:119: Lua TPM rejection: remaining RPM=1 TPM=2 retry=24000ms, reconcile +4, second consume accepted, RPM rejection left TPM=3, Redis TIME OK
    m3_docker_real_test.go:120: redis_version:7.4.12
    m3_docker_real_test.go:134: independent Redis clients, L2 HIT, backfilled L1 survives L2 deletion
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3DockerRedis (0.02s)
=== RUN   TestM3DockerGateway
    m3_docker_real_test.go:142: PostgreSQL 16.16 Migrate twice OK
    m3_docker_real_test.go:143: redis_version:7.4.12
    m3_docker_real_test.go:171: balance=9008 reserved=0 settled=992 events=200
    m3_docker_real_test.go:191: two Gateways -> gRPC -> PGStore + Redis: 200 requests, 199 upstream, 198 SETTLED, 1 REFUNDED, 0 RESERVED, 1 free L2 HIT, SSE 3+2 tokens, 200 events after shutdown, cost sum=992 difference=0
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3DockerGateway (4.24s)
=== RUN   TestM4DockerChaos
    m4_docker_chaos_test.go:42: go build -o <t.TempDir>/worker.exe ./cmd/worker succeeded
    m4_docker_chaos_test.go:44: PostgreSQL 16.16 Migrate twice OK
    m4_docker_chaos_test.go:44: redis_version:7.4.12
    m4_docker_chaos_test.go:102: worker-1 started pid=13764 lease=750ms
    m4_docker_chaos_test.go:135: HTTP 202 batch=YOCZQQ6ESDYJUGPG5UAKUMSOOJ item=1 worker=worker-1 token=9 SQL=RESERVED held=7
    m4_docker_chaos_test.go:102: worker-2 started pid=4932 lease=750ms
    m4_docker_chaos_test.go:106: worker-1 output: {"time":"2026-12-28T21:36:41.316647+08:00","level":"INFO","msg":"worker started","worker_id":"worker-1","concurrency":1,"lease_ttl":750000000}
    m4_docker_chaos_test.go:111: worker-1 Process.Kill() and Wait() confirmed pid=13764 exit status 1
    m4_docker_chaos_test.go:153: takeover observed 809ms after hard kill
    m4_docker_chaos_test.go:172: PostgreSQL item=0 status=completed attempts=1 cost_micros=7 error=""
    m4_docker_chaos_test.go:172: PostgreSQL item=1 status=completed attempts=2 cost_micros=7 error=""
    m4_docker_chaos_test.go:172: PostgreSQL item=2 status=failed attempts=3 cost_micros=0 error="chaos_500"
    m4_docker_chaos_test.go:187: Redis item=1 worker=worker-2 token=14 reclaim_count=1 ACK=completed; item=2 state=dead in fluxgate:q:dlq; upstream calls=1/2/3
    m4_docker_chaos_test.go:202: PostgreSQL SETTLED=2 REFUNDED=1 RESERVED=0 item=1 settlements=1 usage_events=3 usage_cost=14
    m4_docker_chaos_test.go:203: balance_micros=99986 + total_settled_micros=14 initial_balance=100000 difference=0
    m4_docker_chaos_test.go:106: worker-2 output: {"time":"2026-12-28T21:36:41.4861296+08:00","level":"INFO","msg":"worker started","worker_id":"worker-2","concurrency":1,"lease_ttl":750000000}
    m4_docker_chaos_test.go:111: worker-2 Process.Kill() and Wait() confirmed pid=4932 exit status 1
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4DockerChaos (4.78s)
=== RUN   TestM5Metrics
    m5_observability_test.go:151: anonymous scrape, closed -> open, 6+3 tokens, cost=12 micros, six live queue depths, rpm/tpm/redis
--- PASS: TestM5Metrics (0.04s)
=== RUN   TestM5DistributedTrace
=== RUN   TestM5DistributedTrace/miss
    m5_observability_test.go:243: trace_id=123456789012345678901234567890ab 10 spans verified including Settle
=== RUN   TestM5DistributedTrace/sse
    m5_observability_test.go:243: trace_id=123456789012345678901234567890ab 10 spans verified including Settle
=== RUN   TestM5DistributedTrace/refund
    m5_observability_test.go:243: trace_id=123456789012345678901234567890ab 10 spans verified including Refund
--- PASS: TestM5DistributedTrace (0.10s)
    --- PASS: TestM5DistributedTrace/miss (0.07s)
    --- PASS: TestM5DistributedTrace/sse (0.02s)
    --- PASS: TestM5DistributedTrace/refund (0.02s)
=== RUN   TestM5WorkerTrace
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM5WorkerTrace (0.04s)
=== RUN   TestM5Pprof
--- PASS: TestM5Pprof (0.01s)
PASS
ok  	github.com/fluxgate/fluxgate/tests/integration	12.874s
exit=0
> docker compose -f deploy/docker-compose.yml down -v
 Container fluxgate-m3-redis-1 Stopping
 Container fluxgate-m3-postgres-1 Stopping
 Container fluxgate-m3-redis-1 Stopped
 Container fluxgate-m3-redis-1 Removing
 Container fluxgate-m3-redis-1 Removed
 Container fluxgate-m3-postgres-1 Stopped
 Container fluxgate-m3-postgres-1 Removing
 Container fluxgate-m3-postgres-1 Removed
 Network fluxgate-m3_default Removing
 Network fluxgate-m3_default Removed
exit=0
> docker compose -f deploy/docker-compose.yml ps -a
NAME      IMAGE     COMMAND   SERVICE   CREATED   STATUS    PORTS
exit=0
```

### M5 独立复跑

```text
> go test -race -count=3 -run ^TestM5 ./tests/integration ./internal/config
ok  	github.com/fluxgate/fluxgate/tests/integration	3.831s
ok  	github.com/fluxgate/fluxgate/internal/config	3.368s
exit=0
```

### 全栈编排校验

<details>
<summary>docker compose -f deploy/docker-compose.full.yml config · exit=0</summary>

```yaml
name: fluxgate-full
services:
  control:
    command:
      - control
      - -listen
      - :9092
      - -config
      - fluxgate.yaml
    environment:
      FLUXGATE_BOOTSTRAP_KEY_HASH: 098a80cd19662bb45ac0e426fb0289752e5abf360ab4f245b2e890f0a4d2f688
      FLUXGATE_PG_DSN: postgres://fluxgate:fluxgate@postgres:5432/fluxgate?sslmode=disable
    image: fluxgate:m5
    networks:
      default: null
    pull_policy: never
    stop_grace_period: 40s
    volumes:
      - type: bind
        source: <repo-root>\deploy\fluxgate.yaml
        target: /app/fluxgate.yaml
        read_only: true
        bind: {}
    depends_on:
      postgres:
        condition: service_healthy
        required: true
  gateway:
    command:
      - gateway
      - -config
      - fluxgate.yaml
    environment:
      FLUXGATE_PG_DSN: postgres://fluxgate:fluxgate@postgres:5432/fluxgate?sslmode=disable
    image: fluxgate:m5
    networks:
      default: null
    pull_policy: never
    stop_grace_period: 40s
    volumes:
      - type: bind
        source: <repo-root>\deploy\fluxgate.yaml
        target: /app/fluxgate.yaml
        read_only: true
        bind: {}
    depends_on:
      control:
        condition: service_started
        required: true
      mockllm:
        condition: service_healthy
        required: true
      postgres:
        condition: service_healthy
        required: true
      redis:
        condition: service_healthy
        required: true
    healthcheck:
      test:
        - CMD
        - wget
        - -qO-
        - http://127.0.0.1:8080/readyz
      timeout: 2s
      interval: 3s
      retries: 20
    ports:
      - mode: ingress
        host_ip: 127.0.0.1
        target: 8080
        published: "8080"
        protocol: tcp
  grafana:
    environment:
      GF_AUTH_ANONYMOUS_ENABLED: "true"
      GF_AUTH_ANONYMOUS_ORG_ROLE: Viewer
      GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH: /var/lib/grafana/dashboards/fluxgate.json
      GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION: "true"
    image: grafana/grafana:12.1.1
    networks:
      default: null
    volumes:
      - type: bind
        source: <repo-root>\deploy\grafana\provisioning
        target: /etc/grafana/provisioning
        read_only: true
        bind: {}
      - type: bind
        source: <repo-root>\deploy\grafana\dashboards
        target: /var/lib/grafana/dashboards
        read_only: true
        bind: {}
    depends_on:
      prometheus:
        condition: service_started
        required: true
    ports:
      - mode: ingress
        host_ip: 127.0.0.1
        target: 3000
        published: "3000"
        protocol: tcp
  mockllm:
    command:
      - mockllm
      - -addr
      - :9090
    image: fluxgate:m5
    networks:
      default: null
    build:
      context: <repo-root>
      dockerfile: Dockerfile
    healthcheck:
      test:
        - CMD
        - wget
        - -qO-
        - http://127.0.0.1:9090/v1/models
      timeout: 2s
      interval: 3s
      retries: 20
  postgres:
    environment:
      POSTGRES_DB: fluxgate
      POSTGRES_PASSWORD: fluxgate
      POSTGRES_USER: fluxgate
    image: postgres:16-alpine
    networks:
      default: null
    volumes:
      - type: volume
        source: pgdata
        target: /var/lib/postgresql/data
        volume: {}
    healthcheck:
      test:
        - CMD
        - pg_isready
        - -U
        - fluxgate
        - -d
        - fluxgate
      timeout: 3s
      interval: 2s
      retries: 30
  prometheus:
    image: prom/prometheus:v3.5.0
    networks:
      default: null
    volumes:
      - type: bind
        source: <repo-root>\deploy\prometheus.yml
        target: /etc/prometheus/prometheus.yml
        read_only: true
        bind: {}
    depends_on:
      gateway:
        condition: service_started
        required: true
      worker:
        condition: service_started
        required: true
    ports:
      - mode: ingress
        host_ip: 127.0.0.1
        target: 9090
        published: "9090"
        protocol: tcp
  redis:
    command:
      - redis-server
      - --appendonly
      - 'yes'
    image: redis:7-alpine
    networks:
      default: null
    volumes:
      - type: volume
        source: redisdata
        target: /data
        volume: {}
    healthcheck:
      test:
        - CMD
        - redis-cli
        - ping
      timeout: 3s
      interval: 2s
      retries: 30
  worker:
    command:
      - worker
      - -config
      - fluxgate.yaml
      - -metrics-addr
      - :9093
    environment:
      FLUXGATE_PG_DSN: postgres://fluxgate:fluxgate@postgres:5432/fluxgate?sslmode=disable
    image: fluxgate:m5
    networks:
      default: null
    pull_policy: never
    stop_grace_period: 40s
    volumes:
      - type: bind
        source: <repo-root>\deploy\fluxgate.yaml
        target: /app/fluxgate.yaml
        read_only: true
        bind: {}
    depends_on:
      control:
        condition: service_started
        required: true
      mockllm:
        condition: service_healthy
        required: true
      postgres:
        condition: service_healthy
        required: true
      redis:
        condition: service_healthy
        required: true
    healthcheck:
      test:
        - CMD
        - wget
        - -qO-
        - http://127.0.0.1:9093/healthz
      timeout: 2s
      interval: 3s
      retries: 20
    ports:
      - mode: ingress
        host_ip: 127.0.0.1
        target: 9093
        published: "9093"
        protocol: tcp
networks:
  default:
    name: fluxgate-full_default
volumes:
  pgdata:
    name: fluxgate-full_pgdata
  redisdata:
    name: fluxgate-full_redisdata
x-database:
  FLUXGATE_PG_DSN: postgres://fluxgate:fluxgate@postgres:5432/fluxgate?sslmode=disable
x-dependencies:
  control:
    condition: service_started
  mockllm:
    condition: service_healthy
  postgres:
    condition: service_healthy
  redis:
    condition: service_healthy
x-service:
  image: fluxgate:m5
  pull_policy: never
  stop_grace_period: 40s
  volumes:
    - ./fluxgate.yaml:/app/fluxgate.yaml:ro
```

</details>

本机 8080 已有其他进程监听。保留该进程，使用 `FLUXGATE_GATEWAY_PORT=18080` 覆盖宿主机映射。额外检查镜像拉取时出现以下错误。

```text
> docker compose --dry-run -p fluxgate-m5-preview -f deploy/docker-compose.full.yml up -d --build --wait
Image grafana/grafana:12.1.1 Pulling
 Image prom/prometheus:v3.5.0 Pulling
 Image grafana/grafana:12.1.1 Error Get "https://registry-1.docker.io/v2/": EOF
 Image prom/prometheus:v3.5.0 Interrupted
Error response from daemon: Get "https://registry-1.docker.io/v2/": EOF
exit=1
```

### 离线六服务验证

在独立 PowerShell 内沿用上面的工作目录和构建环境。用本机 Go 交叉编译，再挂载到缓存的 `redis:7-alpine` 容器，清空原入口并运行对应的 Go 命令。此覆盖仅用于离线验证，不会替换正式的 [Dockerfile](../Dockerfile)。

```powershell
$env:CGO_ENABLED = '0'
$env:GOOS = 'linux'
$env:GOARCH = 'amd64'
go build -trimpath -ldflags="-s -w" -o "$work/linux/" ./cmd/gateway ./cmd/control ./cmd/worker ./cmd/mockllm
Get-ChildItem "$work/linux" | Select-Object Name,Length
$env:FLUXGATE_GATEWAY_PORT = '18080'
python "$work/smoke.py"
```

```text
Name      Length
----      ------
control 30838944
gateway 31531168
mockllm 28508320
worker  31355040
```

以下两段为临时验证输入。复现时分别保存为工作目录中的 `smoke.yml` 和 `smoke.py`，再执行上方最后一条命令。

<details>
<summary>临时覆盖文件 smoke.yml</summary>

```yaml
x-app: &app
  image: redis:7-alpine
  pull_policy: never
  entrypoint: []
  user: "10001:10001"
  working_dir: /app
  volumes: ["<work-dir>/linux:/usr/local/bin:ro"]
services:
  mockllm: *app
  gateway: *app
  worker: *app
  control: *app
```

</details>

<details>
<summary>联调脚本 smoke.py</summary>

```python
import sys, time, subprocess as sp, json, urllib.request as req, pathlib
root=pathlib.Path(__file__).parent
compose=['docker','compose','-p','fluxgate-m5-smoke','-f','deploy/docker-compose.full.yml','-f',str(root/'smoke.yml')]
def run(*args):
 p=sp.run(compose+list(args),stdout=sp.PIPE,stderr=sp.STDOUT,encoding='utf8',errors='replace')
 print('>',' '.join(compose+list(args))+'\n'+p.stdout+'exit='+str(p.returncode),flush=True)
 p.check_returncode()
opener=req.build_opener(req.ProxyHandler({}))
def api(path,data=None):
 h={'Authorization':'Bearer fluxgate-local-demo','Content-Type':'application/json'} if '/v1/' in path else {}
 r=opener.open(req.Request('http://127.0.0.1:'+path,data=json.dumps(data).encode() if data else None,headers=h),timeout=8)
 body=r.read().decode()
 print(path,r.status,r.headers.get('X-Trace-ID',''),r.headers.get('X-FluxGate-Cache',''))
 if '/v1/' in path: return json.loads(body)
 return body
try:
 run('up','--no-build','-d','--wait','--wait-timeout','50','gateway','worker')
 run('ps')
 item={'model':'mock-gpt','messages':[{'role':'user','content':'demo'}],'temperature':0}
 for _ in range(2): assert api('18080/v1/chat/completions',item)['choices'][0]['message']['content']=='hello'
 b=api('18080/v1/batches',{'items':[item]})
 for _ in range(30):
    time.sleep(.2)
    got=api('18080/v1/batches/'+b['batch_id'])
    if got['status']=='completed':break
 print('batch status',got['status'])
 assert got['status']=='completed'
 api('9093/healthz')
 for port in ['9093','18080']:
    metrics=api(port+'/metrics')
    for line in metrics.splitlines():
        if line.startswith(('fluxgate_queue_depth','fluxgate_billing_cost_micros_total','fluxgate_cache_events_total')):print(line)
    assert 'fluxgate_queue_depth' in metrics and 'fluxgate_billing_cost_micros_total' in metrics
except Exception:
 run('logs','--tail','8','gateway','worker','mockllm','control')
 raise
finally:
 run('down','-v')
```

</details>

<details>
<summary>六服务启动、请求与清理输出</summary>

```text
> docker compose -p fluxgate-m5-smoke -f deploy/docker-compose.full.yml -f <work-dir>\smoke.yml up --no-build -d --wait --wait-timeout 50 gateway worker
 Volume fluxgate-m5-smoke_pgdata Creating
 Volume fluxgate-m5-smoke_pgdata Creating
 Volume fluxgate-m5-smoke_redisdata Creating
 Volume fluxgate-m5-smoke_redisdata Creating
 Network fluxgate-m5-smoke_default Creating
 Network fluxgate-m5-smoke_default Creating
 Volume fluxgate-m5-smoke_redisdata Created
 Volume fluxgate-m5-smoke_redisdata Created
 Volume fluxgate-m5-smoke_pgdata Created
 Volume fluxgate-m5-smoke_pgdata Created
 Network fluxgate-m5-smoke_default Created
 Network fluxgate-m5-smoke_default Created
 Container fluxgate-m5-smoke-mockllm-1 Creating
 Container fluxgate-m5-smoke-postgres-1 Creating
 Container fluxgate-m5-smoke-redis-1 Creating
 Container fluxgate-m5-smoke-postgres-1 Created
 Container fluxgate-m5-smoke-control-1 Creating
 Container fluxgate-m5-smoke-redis-1 Created
 Container fluxgate-m5-smoke-mockllm-1 Created
 Container fluxgate-m5-smoke-control-1 Created
 Container fluxgate-m5-smoke-worker-1 Creating
 Container fluxgate-m5-smoke-gateway-1 Creating
 Container fluxgate-m5-smoke-gateway-1 Created
 Container fluxgate-m5-smoke-worker-1 Created
 Container fluxgate-m5-smoke-mockllm-1 Starting
 Container fluxgate-m5-smoke-postgres-1 Starting
 Container fluxgate-m5-smoke-redis-1 Starting
 Container fluxgate-m5-smoke-postgres-1 Started
 Container fluxgate-m5-smoke-postgres-1 Waiting
 Container fluxgate-m5-smoke-mockllm-1 Started
 Container fluxgate-m5-smoke-mockllm-1 Waiting
 Container fluxgate-m5-smoke-redis-1 Started
 Container fluxgate-m5-smoke-redis-1 Waiting
 Container fluxgate-m5-smoke-postgres-1 Healthy
 Container fluxgate-m5-smoke-control-1 Starting
 Container fluxgate-m5-smoke-control-1 Started
 Container fluxgate-m5-smoke-redis-1 Healthy
 Container fluxgate-m5-smoke-mockllm-1 Healthy
 Container fluxgate-m5-smoke-worker-1 Starting
 Container fluxgate-m5-smoke-gateway-1 Starting
 Container fluxgate-m5-smoke-worker-1 Started
 Container fluxgate-m5-smoke-gateway-1 Started
 Container fluxgate-m5-smoke-control-1 Waiting
 Container fluxgate-m5-smoke-mockllm-1 Waiting
 Container fluxgate-m5-smoke-gateway-1 Waiting
 Container fluxgate-m5-smoke-redis-1 Waiting
 Container fluxgate-m5-smoke-postgres-1 Waiting
 Container fluxgate-m5-smoke-worker-1 Waiting
 Container fluxgate-m5-smoke-postgres-1 Healthy
 Container fluxgate-m5-smoke-control-1 Healthy
 Container fluxgate-m5-smoke-mockllm-1 Healthy
 Container fluxgate-m5-smoke-redis-1 Healthy
 Container fluxgate-m5-smoke-gateway-1 Healthy
 Container fluxgate-m5-smoke-worker-1 Healthy
exit=0
> docker compose -p fluxgate-m5-smoke -f deploy/docker-compose.full.yml -f <work-dir>\smoke.yml ps
NAME                           IMAGE                COMMAND                  SERVICE    CREATED         STATUS                   PORTS
fluxgate-m5-smoke-control-1    redis:7-alpine       "control -listen :90…"   control    9 seconds ago   Up 5 seconds             6379/tcp
fluxgate-m5-smoke-gateway-1    redis:7-alpine       "gateway -config flu…"   gateway    9 seconds ago   Up 3 seconds (healthy)   127.0.0.1:18080->8080/tcp
fluxgate-m5-smoke-mockllm-1    redis:7-alpine       "mockllm -addr :9090"    mockllm    9 seconds ago   Up 7 seconds (healthy)   6379/tcp
fluxgate-m5-smoke-postgres-1   postgres:16-alpine   "docker-entrypoint.s…"   postgres   9 seconds ago   Up 8 seconds (healthy)   5432/tcp
fluxgate-m5-smoke-redis-1      redis:7-alpine       "docker-entrypoint.s…"   redis      9 seconds ago   Up 7 seconds (healthy)   6379/tcp
fluxgate-m5-smoke-worker-1     redis:7-alpine       "worker -config flux…"   worker     9 seconds ago   Up 3 seconds (healthy)   127.0.0.1:9093->9093/tcp
exit=0
18080/v1/chat/completions 200 e3d60b6e8673cb6ad3f7d2487d9b7ea7 MISS
18080/v1/chat/completions 200 9d20d4343711c69f60dd68828ab90ca2 HIT
18080/v1/batches 202 b10fe00833c4a4601d2667d541f0d859
18080/v1/batches/75WINWGJP3LHO2CNWIEUMXXJWL 200 fa019e18d466aea54081c7319f2a1bdd
batch status completed
9093/healthz 200
9093/metrics 200
fluxgate_billing_cost_micros_total{model="mock-gpt"} 5
fluxgate_cache_events_total{outcome="bypass"} 0
fluxgate_cache_events_total{outcome="hit"} 0
fluxgate_cache_events_total{outcome="miss"} 0
fluxgate_queue_depth{queue="default"} 0
fluxgate_queue_depth{queue="delayed"} 0
fluxgate_queue_depth{queue="dlq"} 0
fluxgate_queue_depth{queue="high"} 0
fluxgate_queue_depth{queue="inflight"} 0
fluxgate_queue_depth{queue="low"} 0
18080/metrics 200 dea9176b289158f11d304418c83921cc
fluxgate_billing_cost_micros_total{model="mock-gpt"} 5
fluxgate_cache_events_total{outcome="bypass"} 0
fluxgate_cache_events_total{outcome="hit"} 1
fluxgate_cache_events_total{outcome="miss"} 1
fluxgate_queue_depth{queue="default"} 0
fluxgate_queue_depth{queue="delayed"} 0
fluxgate_queue_depth{queue="dlq"} 0
fluxgate_queue_depth{queue="high"} 0
fluxgate_queue_depth{queue="inflight"} 0
fluxgate_queue_depth{queue="low"} 0
> docker compose -p fluxgate-m5-smoke -f deploy/docker-compose.full.yml -f <work-dir>\smoke.yml down -v
 Container fluxgate-m5-smoke-worker-1 Stopping
 Container fluxgate-m5-smoke-gateway-1 Stopping
 Container fluxgate-m5-smoke-gateway-1 Stopped
 Container fluxgate-m5-smoke-gateway-1 Removing
 Container fluxgate-m5-smoke-gateway-1 Removed
 Container fluxgate-m5-smoke-worker-1 Stopped
 Container fluxgate-m5-smoke-worker-1 Removing
 Container fluxgate-m5-smoke-worker-1 Removed
 Container fluxgate-m5-smoke-control-1 Stopping
 Container fluxgate-m5-smoke-mockllm-1 Stopping
 Container fluxgate-m5-smoke-redis-1 Stopping
 Container fluxgate-m5-smoke-mockllm-1 Stopped
 Container fluxgate-m5-smoke-mockllm-1 Removing
 Container fluxgate-m5-smoke-mockllm-1 Removed
 Container fluxgate-m5-smoke-control-1 Stopped
 Container fluxgate-m5-smoke-control-1 Removing
 Container fluxgate-m5-smoke-control-1 Removed
 Container fluxgate-m5-smoke-postgres-1 Stopping
 Container fluxgate-m5-smoke-redis-1 Stopped
 Container fluxgate-m5-smoke-redis-1 Removing
 Container fluxgate-m5-smoke-redis-1 Removed
 Container fluxgate-m5-smoke-postgres-1 Stopped
 Container fluxgate-m5-smoke-postgres-1 Removing
 Container fluxgate-m5-smoke-postgres-1 Removed
 Volume fluxgate-m5-smoke_pgdata Removing
 Volume fluxgate-m5-smoke_redisdata Removing
 Network fluxgate-m5-smoke_default Removing
 Volume fluxgate-m5-smoke_redisdata Removed
 Volume fluxgate-m5-smoke_pgdata Removed
 Network fluxgate-m5-smoke_default Removed
exit=0
```

</details>

## 相对 M4 的文件清单

### 新增（26）

- `.dockerignore`
- `.github/workflows/ci.yml`
- `Dockerfile`
- `bench/clock_other_test.go`
- `bench/clock_windows_test.go`
- `bench/flamegraph.py`
- `bench/flusher_pg_test.go`
- `bench/proxy_ab_test.go`
- `bench/stampede_ab_test.go`
- `deploy/docker-compose.full.yml`
- `deploy/fluxgate.yaml`
- `deploy/grafana/dashboards/fluxgate.json`
- `deploy/grafana/provisioning/dashboards/dashboards.yml`
- `deploy/grafana/provisioning/datasources/prometheus.yml`
- `deploy/prometheus.yml`
- `docs/M5-acceptance.md`
- `docs/flames/after.svg`
- `docs/flames/before.svg`
- `docs/performance-report.md`
- `internal/config/m5_test.go`
- `internal/observability/metrics.go`
- `internal/observability/metrics_test.go`
- `internal/observability/pprof.go`
- `internal/observability/tracing.go`
- `internal/observability/tracing_test.go`
- `tests/integration/m5_observability_test.go`

### 修改（20）

- `README.md`
- `cmd/worker/main.go`
- `configs/gateway.example.yaml`
- `go.mod`
- `go.sum`
- `internal/adapter/openai/client.go`
- `internal/adapter/openai/stream.go`
- `internal/app/control.go`
- `internal/config/config.go`
- `internal/control/client.go`
- `internal/control/server.go`
- `internal/observability/observability.go`
- `internal/proxy/accounting.go`
- `internal/proxy/chat.go`
- `internal/proxy/server.go`
- `internal/router/attempts.go`
- `internal/router/configured.go`
- `internal/router/router.go`
- `internal/worker/billing.go`
- `internal/worker/runner.go`
