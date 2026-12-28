# FluxGate M3 验收报告

2026-12-28，Windows amd64，工作目录 `<repo-root>`。基线为 `main` 的 `488d593`。所有金额使用整数微美元，1 USD 等于 1,000,000 微美元。

## 验收结论

| 场景 | 实测结果 |
| --- | --- |
| 编译、静态检查和全量竞态回归 | 构建和 vet 均无报错，M1、M2、M3 全部通过。未修改 M1/M2 原有用例 |
| 鉴权和缓存隔离 | 缺失、错误或格式异常的密钥返回 401，吊销与越权返回 403。A、B 各自先 MISS 再 HIT，各仅扣 5 |
| 双桶原子性 | 预估 6、实际 4，剩余 TPM 恢复至 6。申请 7 被拒，剩余 RPM 仍为 2，提示 6 秒后重试。断开 miniredis 后本地桶先放行两次再拒绝 |
| 回环 HTTP → gRPC → 内存账本 | 初始余额 50，100 个并发请求中成功 10 个，90 个返回 402，余额 0，预扣 0，累计扣款 50 |
| 真实 PostgreSQL 并发事务 | 初始余额 100，100 个并发预扣中成功 10 个，拒绝 90 个。重复结算、退款均未改变已完成的账务，批量重放新增 0 条 |
| 真实双网关 → gRPC → PostgreSQL 与 Redis | JSON、SSE 共 200 次，198 笔结算、1 笔退款、1 次免费 L2 命中。预扣余额与未完成记录均为 0，余额 9,008 加累计扣款 992 等于 10,000 |
| 停机和泄漏 | 内存与真实数据库两轮均收到 200/200 条事件。M3 集成用例在资源清理后逐个执行 `goleak.VerifyNone(t)`，无自定义豁免 |
| 故障注入 | 取消共享请求发起人后其余等待者成功，回源扣款一次。预扣或结算已提交但响应丢失时通过同一 ID 退款或重试。持续失败时停机显式返回错误 |

### 核心包语句覆盖率

| 包 | 覆盖率 | 85% 门槛 |
| --- | ---: | --- |
| `internal/auth` | 95.0% | 通过 |
| `internal/cache` | 96.2% | 通过 |
| `internal/control` | 97.2% | 通过 |
| `internal/ledger` | 91.1% | 通过 |
| `internal/ratelimit` | 98.6% | 通过 |

覆盖率采用下方全量 `-race -cover` 的包内计数。生成的 Protobuf 包、迁移包没有独立单测，跨包调用不计入该数字。实际 RPC、迁移和 SQL 事务分别由回环与 Docker 用例验证。模型上游由本机 OpenAI 兼容 Mock 提供，未调用外部模型。

## 复核环境

下列 PowerShell 环境在每次工具链调用前重设。各段分别记录执行命令和输出，保留空输出说明，统一换行、帮助文本缩进及行尾空格。

```powershell
$env:Path = [Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [Environment]::GetEnvironmentVariable('Path','User')
$env:GOTMPDIR = "$env:LOCALAPPDATA\Temp"
$env:GOCACHE = "$env:LOCALAPPDATA\Temp\fluxgate-go-build"
$env:CGO_ENABLED = '1'
[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
```

```powershell
go version
gcc --version
make --version
protoc --version
protoc-gen-go --version
protoc-gen-go-grpc --version
docker version --format '{{.Server.Version}}'
docker compose version
```

```text
go version go1.27.5 windows/amd64
gcc.exe (GCC) 16.2.0
Copyright (C) 2026 Free Software Foundation, Inc.
This is free software; see the source for copying conditions.  There is NO
warranty; not even for MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.

GNU Make 4.4.1
Built for x86_64-w64-mingw32
Copyright (C) 1988-2023 Free Software Foundation, Inc.
License GPLv3+: GNU GPL version 3 or later <https://gnu.org/licenses/gpl.html>
This is free software: you are free to change and redistribute it.
There is NO WARRANTY, to the extent permitted by law.
libprotoc 37.1
protoc-gen-go.exe v1.36.12
protoc-gen-go-grpc 1.6.2
29.9.3
Docker Compose version v5.7.0
```

退出码为 0。

```powershell
go mod verify
```

```text
all modules verified
```

退出码为 0。

```powershell
make proto
```

```text
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative api/proto/control/v1/control.proto
```

退出码为 0。

```powershell
git -c core.safecrlf=false diff --exit-code -- api/proto/control/v1
```

退出码为 0，命令无输出。

```powershell
gofmt -l cmd internal migrations tests
```

退出码为 0，命令无输出。

## 构建、检查和全量回归

```powershell
go build ./...
```

退出码为 0，命令无输出。

```powershell
go vet ./...
```

退出码为 0，命令无输出。

```powershell
go test -race -count=1 -cover ./...
```

```text
	github.com/fluxgate/fluxgate/api/proto/control/v1		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/allinone	4.828s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/control	4.659s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/gateway	4.167s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/cmd/mockllm	4.769s	coverage: 95.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter	1.718s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/adapter/openai	4.809s	coverage: 96.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/app	4.357s	coverage: 85.4% of statements
ok  	github.com/fluxgate/fluxgate/internal/auth	2.498s	coverage: 95.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/cache	2.230s	coverage: 96.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/circuitbreaker	1.513s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/config	3.023s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/control	2.552s	coverage: 97.2% of statements
ok  	github.com/fluxgate/fluxgate/internal/httpapi	1.668s	coverage: 100.0% of statements
ok  	github.com/fluxgate/fluxgate/internal/ledger	2.722s	coverage: 91.1% of statements
ok  	github.com/fluxgate/fluxgate/internal/mockllm	2.052s	coverage: 95.3% of statements
ok  	github.com/fluxgate/fluxgate/internal/observability	2.745s	coverage: 93.5% of statements
ok  	github.com/fluxgate/fluxgate/internal/proxy	4.110s	coverage: 86.4% of statements
ok  	github.com/fluxgate/fluxgate/internal/ratelimit	1.971s	coverage: 98.6% of statements
ok  	github.com/fluxgate/fluxgate/internal/router	3.591s	coverage: 98.1% of statements
	github.com/fluxgate/fluxgate/migrations		coverage: 0.0% of statements
ok  	github.com/fluxgate/fluxgate/tests/integration	8.897s	coverage: [no statements]
```

退出码为 0。

## 无 Docker 的 M3 端到端测试

本轮未设置真实中间件环境变量。三项 Docker 用例按设计跳过，下一节单独运行。限流场景主动关闭 miniredis，日志中的两条连接拒绝来自该故障注入。

```powershell
go test -race -v -count=1 -run '^TestM3' ./tests/integration
```

```text
=== RUN   TestM3AuthAndIsolation
    m3_control_ledger_test.go:208: balance=95 reserved=0 settled=5 events=2
    m3_control_ledger_test.go:208: balance=95 reserved=0 settled=5 events=2
    m3_control_ledger_test.go:210: 401 missing/malformed/unknown, 403 revoked/model, probes exempt, tenant A/B each MISS then HIT
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3AuthAndIsolation (0.04s)
=== RUN   TestM3RateLimit
redis: 2026/12/28 17:07:25 pool.go:914: redis: connection pool: failed to dial after 1 attempts: dial tcp 127.0.0.1:65464: connectex: No connection could be made because the target machine actively refused it.
redis: 2026/12/28 17:07:25 pool.go:914: redis: connection pool: failed to dial after 1 attempts: dial tcp 127.0.0.1:65464: connectex: No connection could be made because the target machine actively refused it.
    m3_control_ledger_test.go:236: estimate 6 actual 4, TPM restored to 6, 7 rejected with RPM unchanged at 2 and Retry-After 6s, local fallback allowed two then denied
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3RateLimit (0.06s)
=== RUN   TestM3GatewayConcurrency
    m3_control_ledger_test.go:265: balance=0 reserved=0 settled=50 events=100
    m3_control_ledger_test.go:266: 100 concurrent HTTP requests, 10 paid, 90 HTTP 402, accounting difference 0
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3GatewayConcurrency (0.16s)
=== RUN   TestM3Drain200
    m3_control_ledger_test.go:277: balance=1000 reserved=0 settled=1000 events=200
    m3_control_ledger_test.go:278: 200 requests, immediate shutdown, three full batches and eight tail events, zero lost
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3Drain200 (0.60s)
=== RUN   TestM3GatewayTiered
    m3_control_ledger_test.go:302: balance=95 reserved=0 settled=5 events=3
    m3_control_ledger_test.go:303: gateway 1 MISS, gateway 2 L2 HIT, L2 cleared, gateway 2 L1 HIT, one origin call
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3GatewayTiered (0.03s)
=== RUN   TestM3RefundAndCancellation
    m3_control_ledger_test.go:326: balance=500 reserved=0 settled=0 events=4
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3RefundAndCancellation (0.02s)
=== RUN   TestM3CanceledSharedOwner
    m3_control_ledger_test.go:384: balance=95 reserved=0 settled=5 events=2
    m3_control_ledger_test.go:385: canceled owner, surviving waiter, one upstream debit and two events
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3CanceledSharedOwner (0.02s)
=== RUN   TestM3MemContract
    m3_control_ledger_test.go:465: 100 concurrent reservations: 10 paid, 90 insufficient, balance=0 reserved=0 settled=100 difference=0; idempotent reserve/settle/refund and batches (2 then 0 inserts)
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3MemContract (0.02s)
=== RUN   TestM3DockerPostgres
    m3_docker_real_test.go:61: set FLUXGATE_TEST_PG_DSN to run PostgreSQL tests
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- SKIP: TestM3DockerPostgres (0.00s)
=== RUN   TestM3DockerRedis
    m3_docker_real_test.go:92: set FLUXGATE_TEST_REDIS_ADDR to run Redis tests
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- SKIP: TestM3DockerRedis (0.00s)
=== RUN   TestM3DockerGateway
    m3_docker_real_test.go:140: set both Docker test variables
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- SKIP: TestM3DockerGateway (0.00s)
PASS
ok  	github.com/fluxgate/fluxgate/tests/integration	4.009s
```

退出码为 0。

## 真实 Docker 联调和清理

本机已有官方 Redis 7 Alpine 镜像。Docker Hub 的 PostgreSQL 拉取请求返回 EOF，改用 Google 的 Docker Hub 缓存 `mirror.gcr.io/library/postgres:16-alpine` 获取官方 linux/amd64 镜像。导入前逐层核对 SHA-256，Docker 导入的清单摘要为 `sha256:a21b89cba8b1d2fde2c32d6bf5b50d540ab370ac05e93dfc63ad36a8893341ae`。临时下载文件已删除，Docker 本地镜像保留以便复跑。

Compose 项目名为 `fluxgate-m3`，两个服务只绑定回环端口。脚本检查真实数据库版本，重复执行迁移，并读取账本、用量表和 Redis 桶中的值。两个网关各自拥有独立 L1 和 Redis 客户端。测试使用独立随机租户与键，未执行全库清空。

```powershell
docker compose -f deploy/docker-compose.yml up -d --wait
```

```text
 Network fluxgate-m3_default Creating
 Network fluxgate-m3_default Creating
 Network fluxgate-m3_default Created
 Network fluxgate-m3_default Created
 Container fluxgate-m3-redis-1 Creating
 Container fluxgate-m3-postgres-1 Creating
 Container fluxgate-m3-redis-1 Created
 Container fluxgate-m3-postgres-1 Created
 Container fluxgate-m3-redis-1 Starting
 Container fluxgate-m3-postgres-1 Starting
 Container fluxgate-m3-redis-1 Started
 Container fluxgate-m3-postgres-1 Started
 Container fluxgate-m3-redis-1 Waiting
 Container fluxgate-m3-postgres-1 Waiting
 Container fluxgate-m3-redis-1 Healthy
 Container fluxgate-m3-postgres-1 Healthy
```

退出码为 0。

```powershell
docker compose -f deploy/docker-compose.yml ps
```

```text
NAME                     IMAGE                COMMAND                  SERVICE    CREATED         STATUS                   PORTS
fluxgate-m3-postgres-1   postgres:16-alpine   "docker-entrypoint.s…"   postgres   9 seconds ago   Up 7 seconds (healthy)   127.0.0.1:15432->5432/tcp
fluxgate-m3-redis-1      redis:7-alpine       "docker-entrypoint.s…"   redis      9 seconds ago   Up 8 seconds (healthy)   127.0.0.1:16379->6379/tcp
```

退出码为 0。

```powershell
$env:FLUXGATE_TEST_REDIS_ADDR='127.0.0.1:16379'
$env:FLUXGATE_TEST_PG_DSN='postgres://fluxgate:fluxgate@127.0.0.1:15432/fluxgate?sslmode=disable'
go test -race -v -count=1 -run '^TestM3Docker' ./tests/integration
```

```text
=== RUN   TestM3DockerPostgres
    m3_docker_real_test.go:61: PostgreSQL 16.16 Migrate twice OK
    m3_control_ledger_test.go:465: 100 concurrent reservations: 10 paid, 90 insufficient, balance=0 reserved=0 settled=100 difference=0; idempotent reserve/settle/refund and batches (2 then 0 inserts)
    m3_docker_real_test.go:87: estimate=10 metered=25 collectible=15 extra=5 balance=0, both negative CHECKs rejected
    m3_control_ledger_test.go:38: goleak.VerifyNone passed without exclusions
--- PASS: TestM3DockerPostgres (0.58s)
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
--- PASS: TestM3DockerGateway (3.92s)
PASS
ok  	github.com/fluxgate/fluxgate/tests/integration	7.708s
```

退出码为 0。

```powershell
docker compose -f deploy/docker-compose.yml down -v
```

```text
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
```

退出码为 0。

```powershell
docker compose -f deploy/docker-compose.yml ps -a
```

```text
NAME      IMAGE     COMMAND   SERVICE   CREATED   STATUS    PORTS
```

退出码为 0。

```powershell
docker volume ls --filter 'label=com.docker.compose.project=fluxgate-m3'
```

```text
DRIVER    VOLUME NAME
```

退出码为 0。

## 启动、超时、重试与故障路径

```powershell
go test -race -count=1 -v -run '^(TestAuthenticatedAllInOne|TestControlCommand|TestPerCallTimeoutAndForcedStop|TestAccounting.*|TestFlusher.*)$' ./internal/app ./internal/control ./internal/proxy ./internal/ledger
```

```text
=== RUN   TestControlCommand
Usage of control:
  -listen string
        private gRPC listener (default "127.0.0.1:9092")
--- PASS: TestControlCommand (0.01s)
=== RUN   TestAuthenticatedAllInOne
--- PASS: TestAuthenticatedAllInOne (0.02s)
PASS
ok  	github.com/fluxgate/fluxgate/internal/app	3.892s
=== RUN   TestPerCallTimeoutAndForcedStop
--- PASS: TestPerCallTimeoutAndForcedStop (0.02s)
PASS
ok  	github.com/fluxgate/fluxgate/internal/control	2.205s
=== RUN   TestAccountingAmbiguousRPC
--- PASS: TestAccountingAmbiguousRPC (0.05s)
=== RUN   TestAccountingPersistentFailure
--- PASS: TestAccountingPersistentFailure (0.14s)
PASS
ok  	github.com/fluxgate/fluxgate/internal/proxy	3.990s
=== RUN   TestFlusher
--- PASS: TestFlusher (0.04s)
=== RUN   TestFlusherFailedDrain
--- PASS: TestFlusherFailedDrain (0.14s)
PASS
ok  	github.com/fluxgate/fluxgate/internal/ledger	2.455s
```

退出码为 0。

## M3 热路径基准

| 路径 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| BenchmarkAuthHit | 241.6 | 128 | 2 |
| BenchmarkConsumeLocal | 81.96 | 16 | 1 |
| BenchmarkConsumeLua | 263910 | 226053 | 915 |
| BenchmarkReserveSettle | 207.9 | 151 | 1 |
| BenchmarkTieredL1 | 39.08 | 8 | 1 |

`AuthHit` 包含 Bearer 解析、SHA-256 和本地缓存查找。`ConsumeLua` 包含回环网络和 miniredis 的 Lua 解释器开销，仅用于回归比较。`ReserveSettle` 使用 MemStore，每轮完成预扣、结算后移除该基准记录以限制内存。`TieredL1` 为两级缓存首层命中。单次本机基准不能预测生产环境的吞吐或尾延迟。

```powershell
go test -run '^$' '-bench=Benchmark(AuthHit|ConsumeLocal|ConsumeLua|ReserveSettle|TieredL1)$' -benchmem -benchtime=1s ./internal/auth ./internal/ratelimit ./internal/ledger ./internal/cache
```

```text
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/auth
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkAuthHit-16    	 4857069	       241.6 ns/op	     128 B/op	       2 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/auth	1.332s
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/ratelimit
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkConsumeLocal-16    	14448187	        81.96 ns/op	      16 B/op	       1 allocs/op
BenchmarkConsumeLua-16      	    4474	    263910 ns/op	  226053 B/op	     915 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/ratelimit	2.499s
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/ledger
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkReserveSettle-16    	 5759649	       207.9 ns/op	     151 B/op	       1 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/ledger	1.321s
goos: windows
goarch: amd64
pkg: github.com/fluxgate/fluxgate/internal/cache
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkTieredL1-16    	26660090	        39.08 ns/op	       8 B/op	       1 allocs/op
PASS
ok  	github.com/fluxgate/fluxgate/internal/cache	1.162s
```

退出码为 0。

## 设计范围与运行限制

- 未开启鉴权时保留 M2 缓存键。开启鉴权后按租户划分缓存和共享加载，按密钥 ID 限流。命中或跟随共享请求不预扣，上报零费用并回补该请求预估的 TPM。已验证的密钥默认缓存 10 秒，吊销生效存在对应延迟。
- 预扣与结算按服务端生成的账务 ID 幂等。真实计价超过可收金额时，记录中的 `actual_micros` 保留真实计价，账户累计和用量费用按实际收取金额计算。流请求主动要求上游返回 Usage，未得到用量时退回预扣。
- 0 丢单结论适用于以上正常排空与可恢复故障。队列驻留内存，进程强杀、长时间控制面不可达或重试耗尽可能造成事件未写入或预扣未终结，需按请求 ID 对账。降级时各进程的本地桶独立，无法维持跨副本的统一上限。
- 控制面使用明文 gRPC 并默认监听本机。部署到跨主机环境时需要受保护的网络与传输安全措施。

## 相对 M2 的文件清单

共 46 个文件，其中新增 34 个，修改 12 个。A 表示新增，M 表示修改。

```text
M	Makefile
M	README.md
A	api/proto/control/v1/control.pb.go
A	api/proto/control/v1/control.proto
A	api/proto/control/v1/control_grpc.pb.go
A	cmd/control/main.go
A	cmd/control/main_test.go
M	configs/gateway.example.yaml
A	deploy/docker-compose.yml
A	docs/M3-acceptance.md
M	go.mod
M	go.sum
A	internal/app/control.go
A	internal/app/control_test.go
M	internal/app/gateway.go
A	internal/auth/auth.go
A	internal/auth/auth_test.go
M	internal/cache/cache.go
A	internal/cache/redis.go
M	internal/cache/singleflight.go
A	internal/cache/tiered.go
A	internal/cache/tiered_test.go
M	internal/config/config.go
A	internal/config/m3_test.go
A	internal/control/client.go
A	internal/control/control_test.go
A	internal/control/server.go
A	internal/ledger/flusher.go
A	internal/ledger/postgres.go
A	internal/ledger/postgres_test.go
A	internal/ledger/pricing.go
A	internal/ledger/store.go
A	internal/ledger/store_test.go
M	internal/observability/observability.go
A	internal/proxy/accounting.go
A	internal/proxy/accounting_test.go
M	internal/proxy/chat.go
M	internal/proxy/server.go
A	internal/ratelimit/limiter.go
A	internal/ratelimit/limiter_test.go
A	internal/ratelimit/lua/consume.lua
A	internal/ratelimit/lua/reconcile.lua
A	migrations/001_init.sql
A	migrations/migrations.go
A	tests/integration/m3_control_ledger_test.go
A	tests/integration/m3_docker_real_test.go
```
