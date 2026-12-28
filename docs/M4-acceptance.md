# FluxGate M4 验收记录

2026-12-28，Windows amd64，M3 基线 `4481a30`，Go 1.27.5，GCC 16.2.0，Docker Desktop Engine 29.9.3。Redis 7.4.12 和 PostgreSQL 16.16 来自 [Compose 配置](../deploy/docker-compose.yml)。

## 验收结果

真实 Worker 进程在已预扣、上游仍阻塞时被强杀。第二个进程接管同一个子项，最终收到两个成功结果，一个持续失败的子项进入死信队列。批次终态为 `completed`。接管项实际调用上游两次，账务仅结算一次。租户初始余额 100000 微美元，最终余额 99986，累计结算 14，悬挂预扣和对账差额均为 0。

| 验收项 | 无 Docker 测试变量 | 连接 Redis 7 和 PostgreSQL 16 |
| --- | ---: | ---: |
| `internal/queue` 语句覆盖率 | 96.6% | 96.6% |
| `internal/batch` 语句覆盖率 | 92.2% | 97.3% |
| `internal/worker` 语句覆盖率 | 91.4% | 91.4% |
| 全量 `-race -count=1 -cover` | 通过 | 通过 |

未新增队列库或 Go 模块。M4 默认关闭。配置和 API 示例见 [README](../README.md#启用-m4-批处理)。

## 本机复跑

在仓库根目录执行，使用专用测试库和 Redis 实例。真实测试会写入随机租户及批次，并在默认队列前缀下启动消费者。不要连接共享生产队列。以下 PowerShell 命令为复跑示例，使用独立临时缓存目录。

```powershell
$env:Path = [Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [Environment]::GetEnvironmentVariable('Path','User')
$work = Join-Path $env:TEMP ('fluxgate-m4-' + [guid]::NewGuid().ToString('N'))
$env:GOTMPDIR = Join-Path $work 'tmp'
$env:GOCACHE = Join-Path $work 'cache'
New-Item -ItemType Directory -Force $env:GOTMPDIR,$env:GOCACHE | Out-Null
$env:TEMP = $env:GOTMPDIR
$env:TMP = $env:GOTMPDIR
$env:CGO_ENABLED = '1'
Remove-Item Env:FLUXGATE_TEST_REDIS_ADDR, Env:FLUXGATE_TEST_PG_DSN -ErrorAction SilentlyContinue
go build ./...
go vet ./...
make worker
go test -race -count=1 -cover ./...
go test -race -count=1 -v -run '^TestM4' ./tests/integration
docker compose -f deploy/docker-compose.yml up -d --wait
try {
    $env:FLUXGATE_TEST_REDIS_ADDR = '127.0.0.1:16379'
    $env:FLUXGATE_TEST_PG_DSN = 'postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
    go test -race -count=1 -cover ./...
    go test -race -v -count=1 -run '^TestM4DockerChaos$' ./tests/integration
    go test '-run=^$' '-bench=.' -benchmem -benchtime=1s ./internal/queue ./internal/batch
} finally {
    docker compose -f deploy/docker-compose.yml down -v
    docker compose -f deploy/docker-compose.yml ps -a
    Get-Process -Name worker -ErrorAction SilentlyContinue
    Remove-Item Env:FLUXGATE_TEST_REDIS_ADDR, Env:FLUXGATE_TEST_PG_DSN -ErrorAction SilentlyContinue
}
```

本次 `go build ./...`、`go vet ./...` 均以 0 退出，无诊断。`make worker` 执行 `go build -o bin/ ./cmd/worker`，生成 40684032 字节的 `worker.exe`，核验后移除。混沌用例另行在 `t.TempDir()` 现场编译。父测试进程启用竞态检测，子进程使用普通 `go build`。

## 真实强杀测试完整输出

[混沌测试](../tests/integration/m4_docker_chaos_test.go) 通过回环端口启动 Gateway、gRPC Control 和可控上游。Worker 1 领取阻塞项后，测试先查询 PostgreSQL 的 `RESERVED` 记录和 Redis 的持有者，再启动 Worker 2，等它开始处理持续失败项，随后对 Worker 1 调用 `Process.Kill()`。取回进程状态后释放上游。750 毫秒租约到期后，回收器吊销旧令牌，Worker 2 重新领取。计时从第一个进程退出到结果、账务和 ACK 均可查。两个进程的 `exit status 1` 来自测试主动终止进程，第二次终止发生在所有业务断言完成后。

```text
=== RUN   TestM4DockerChaos
    m4_docker_chaos_test.go:42: go build -o <t.TempDir>/worker.exe ./cmd/worker succeeded
    m4_docker_chaos_test.go:44: PostgreSQL 16.16 Migrate twice OK
    m4_docker_chaos_test.go:44: redis_version:7.4.12
    m4_docker_chaos_test.go:102: worker-1 started pid=44852 lease=750ms
    m4_docker_chaos_test.go:135: HTTP 202 batch=BOTWEN5PLVMRZ25GNNAC2KGI54 item=1 worker=worker-1 token=23 SQL=RESERVED held=7
    m4_docker_chaos_test.go:102: worker-2 started pid=41808 lease=750ms
    m4_docker_chaos_test.go:106: worker-1 output: {"time":"2026-12-28T17:56:18.7273384+08:00","level":"INFO","msg":"worker started","worker_id":"worker-1","concurrency":1,"lease_ttl":750000000}
    m4_docker_chaos_test.go:111: worker-1 Process.Kill() and Wait() confirmed pid=44852 exit status 1
    m4_docker_chaos_test.go:153: takeover observed 795ms after hard kill
    m4_docker_chaos_test.go:172: PostgreSQL item=0 status=completed attempts=1 cost_micros=7 error=""
    m4_docker_chaos_test.go:172: PostgreSQL item=1 status=completed attempts=2 cost_micros=7 error=""
    m4_docker_chaos_test.go:172: PostgreSQL item=2 status=failed attempts=3 cost_micros=0 error="chaos_500"
    m4_docker_chaos_test.go:187: Redis item=1 worker=worker-2 token=28 reclaim_count=1 ACK=completed; item=2 state=dead in fluxgate:q:dlq; upstream calls=1/2/3
    m4_docker_chaos_test.go:202: PostgreSQL SETTLED=2 REFUNDED=1 RESERVED=0 item=1 settlements=1 usage_events=3 usage_cost=14
    m4_docker_chaos_test.go:203: balance_micros=99986 + total_settled_micros=14 initial_balance=100000 difference=0
    m4_docker_chaos_test.go:106: worker-2 output: {"time":"2026-12-28T17:56:18.9025222+08:00","level":"INFO","msg":"worker started","worker_id":"worker-2","concurrency":1,"lease_ttl":750000000}
    m4_docker_chaos_test.go:111: worker-2 Process.Kill() and Wait() confirmed pid=41808 exit status 1
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4DockerChaos (4.37s)
PASS
ok  	github.com/fluxgate/fluxgate/tests/integration	7.496s
```

## 无 Docker 的 M4 集成测试

[集成测试](../tests/integration/m4_batch_test.go) 覆盖幂等提交、鉴权和租户隔离、取消、输入校验、僵尸 Worker 三种迟到操作、先入五个低优先级再入五个高优先级、等抖动重试、死信重放、Webhook 首次 500 再成功及停机排空。无环境变量时只跳过真实强杀用例。每个用例注册无忽略项的 `goleak.VerifyNone`。

```text
=== RUN   TestM4BatchLifecycle
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4BatchLifecycle (0.06s)
=== RUN   TestM4BatchValidation
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4BatchValidation (0.01s)
=== RUN   TestM4Fencing
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4Fencing (0.02s)
=== RUN   TestM4Priority
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4Priority (0.06s)
=== RUN   TestM4RetryDLQReplay
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4RetryDLQReplay (0.16s)
=== RUN   TestM4Webhook
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4Webhook (0.06s)
=== RUN   TestM4GracefulShutdown
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- PASS: TestM4GracefulShutdown (0.02s)
=== RUN   TestM4DockerChaos
    m4_docker_chaos_test.go:33: set FLUXGATE_TEST_REDIS_ADDR and FLUXGATE_TEST_PG_DSN for OS process chaos
    m4_batch_test.go:37: goleak.VerifyNone passed without exclusions
--- SKIP: TestM4DockerChaos (0.00s)
PASS
ok  	github.com/fluxgate/fluxgate/tests/integration	4.041s
```

## 全量回归输出

### 不设置 Docker 测试变量

```text
	github.com/fluxgate/fluxgate/api/proto/control/v1		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/allinone	4.755s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/control	4.813s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/gateway	4.552s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/mockllm	4.726s	coverage: 95.2% of statements
ok  	github.com/fluxgate/fluxgate/cmd/worker	4.833s	coverage: 67.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter	1.763s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter/openai	3.633s	coverage: 96.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/app	4.946s	coverage: 77.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/auth	2.595s	coverage: 95.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/batch	2.578s	coverage: 92.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/cache	2.346s	coverage: 96.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/circuitbreaker	1.625s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/config	3.359s	coverage: 98.9% of statements
ok  	github.com/fluxgate/fluxgate/internal/control	2.803s	coverage: 97.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/httpapi	1.982s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/ledger	2.902s	coverage: 91.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/mockllm	2.104s	coverage: 95.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/observability	3.329s	coverage: 93.5% of statements
ok  	github.com/fluxgate/fluxgate/internal/proxy	3.486s	coverage: 86.9% of statements
ok  	github.com/fluxgate/fluxgate/internal/queue	2.370s	coverage: 96.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/ratelimit	2.211s	coverage: 98.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/router	2.868s	coverage: 96.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/webhook	2.725s	coverage: 86.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/worker	2.855s	coverage: 91.4% of statements
	github.com/fluxgate/fluxgate/migrations		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/tests/integration	8.212s	coverage: [no statements]
```

### 设置两个 Docker 测试变量

[存储契约](../internal/batch/store_test.go) 在内存和 PostgreSQL 两种实现上运行相同断言，使用独立测试 schema 验证并发终态、计数和事务锁。Go 按包统计语句覆盖率，跨包集成调用不会记入 `migrations` 的包内覆盖率。强杀测试另外检查了连续两次迁移。

```text
	github.com/fluxgate/fluxgate/api/proto/control/v1		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/allinone	5.219s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/control	5.197s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/gateway	7.051s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/mockllm	5.616s	coverage: 95.2% of statements
ok  	github.com/fluxgate/fluxgate/cmd/worker	5.587s	coverage: 67.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter	1.968s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter/openai	3.771s	coverage: 96.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/app	5.040s	coverage: 77.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/auth	2.907s	coverage: 95.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/batch	4.231s	coverage: 97.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/cache	2.907s	coverage: 96.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/circuitbreaker	1.653s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/config	3.922s	coverage: 98.9% of statements
ok  	github.com/fluxgate/fluxgate/internal/control	3.266s	coverage: 97.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/httpapi	1.771s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/ledger	3.034s	coverage: 91.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/mockllm	2.420s	coverage: 95.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/observability	5.416s	coverage: 93.5% of statements
ok  	github.com/fluxgate/fluxgate/internal/proxy	4.112s	coverage: 86.9% of statements
ok  	github.com/fluxgate/fluxgate/internal/queue	2.711s	coverage: 96.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/ratelimit	2.453s	coverage: 98.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/router	3.211s	coverage: 96.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/webhook	2.997s	coverage: 86.7% of statements
ok  	github.com/fluxgate/fluxgate/internal/worker	3.092s	coverage: 91.4% of statements
	github.com/fluxgate/fluxgate/migrations		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/tests/integration	20.310s	coverage: [no statements]
```

## 基准测试

队列每次操作包含一次入队、一次领取和一次确认。miniredis 的进程内 Lua 执行也计入分配统计，真实 Redis 的内存数据仅反映 Go 客户端。批处理每次创建一个单项内存批次、标记运行再提交成功终态。数据来自本机单轮串行测试，未测生产并发吞吐。

```text
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/queue
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkEnqueueClaimAck-16         	    1352	   1003360 ns/op	  738110 B/op	    3175 allocs/op
BenchmarkRedisEnqueueClaimAck-16    	     458	   2188867 ns/op	    5534 B/op	     109 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/queue	2.532s
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/batch
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkMemCreateStartFinish-16    	  495345	      2156 ns/op	    2050 B/op	      16 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/batch	1.200s
```

## 恢复机制与边界

- [七个 Lua 操作](../internal/queue/lua) 共用一次 Redis TIME 采样及令牌检查。严格优先级下同级 FIFO。默认成功元数据保留 24 小时。领取和回收使用全局递增序列，续租、确认、失败处理还会拒绝已经到期的租约。
- Worker 通过 [共享路由](../internal/router/attempts.go) 执行非流式请求。每次领取内可以发生 M2 故障转移，批次的 `max_retries` 按领取次数计算。普通重试保留预扣，成功后结算，无用量或最终失败时退款。
- [存储状态机](../internal/batch/store.go) 将终态、进度计数和待结算标记原子落库。回收器分页修复漏入队、进入死信后尚未写回的失败状态和待结算项。账务收据和事件均按固定请求 ID 去重。上游执行本身允许重投。
- 死信重放沿用队列任务 ID、递增代数并创建关联的单项批次。这样可以保留原批次的不可变失败项和已关闭的退款记录。人工重放前应确认原子项已进入 `failed`。
- Webhook 由首次终态提交方发起，网络异常、429 和 5xx 触发有界重试。接收端需按批次 ID 去重。没有持久化的回调重投服务，若提交方在终态落库后、回调完成前被强杀，可能留下 `pending`。本次强杀点位于上游调用期间。
- 本次验证覆盖 Worker 进程故障、回收与账务一致性。未模拟 Redis 全量数据丢失、主从切换或跨机网络分区。

## 清理输出

执行 `docker compose -f deploy/docker-compose.yml down -v` 和 `ps -a`，再按 Compose 项目标签、进程名及本次临时目录和 `bin` 检查。

```text
 Container fluxgate-m3-redis-1 Stopping
 Container fluxgate-m3-postgres-1 Stopping
 Container fluxgate-m3-postgres-1 Stopped
 Container fluxgate-m3-postgres-1 Removing
 Container fluxgate-m3-postgres-1 Removed
 Container fluxgate-m3-redis-1 Stopped
 Container fluxgate-m3-redis-1 Removing
 Container fluxgate-m3-redis-1 Removed
 Network fluxgate-m3_default Removing
 Network fluxgate-m3_default Removed
NAME      IMAGE     COMMAND   SERVICE   CREATED   STATUS    PORTS
containers=0 volumes=0 networks=0 worker_processes=0 worker_binaries=0
```
