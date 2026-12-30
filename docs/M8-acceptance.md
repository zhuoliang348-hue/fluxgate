# FluxGate M8 验收记录

2026-12-30 完成 M8 验收，随后在 `d9b6e18` 上验证 M8.1 增量修复。DeepSeek 和阿里云 BSS 真实余额查询均通过。构建、静态检查、全量竞态回归和本地 CI 集成筛选通过，23 个受检包的覆盖率均高于 85%。

## M8.1 多上游启动与充值入口

设置 `DEEPSEEK_API_KEY`、`DASHSCOPE_API_KEY` 和仅用于本地演示的管理令牌后，在仓库根目录启动。管理令牌至少需要 16 个非空格可打印 ASCII 字符。示例将网关与指标端口绑定到本机回环地址。

```powershell
go run ./cmd/allinone -config configs/gateway.live.example.yaml -admin-token $env:FLUXGATE_ADMIN_TOKEN
```

打开 [控制台](http://127.0.0.1:8080/admin/)，登录后进入「租户与余额」。上方展示厂商原币余额、明细、低余额预警和上次探测时间。下方「充值」只增加租户在网关内的可用预算。厂商账户的实际付款需通过余额卡片或弹窗下方的「厂商官网充值入口」前往收银台。单机模式使用内存存储，重启后租户预算和管理变更会重置。

| `allinone` 参数 | 已有 `local-mock` | 未配置 `local-mock` |
| --- | --- | --- |
| 省略 `-mock-addr` | 在默认端口启动，仅更新该项的地址、推理密钥和模型 | 仅使用配置文件中的上游 |
| `-mock-addr=` | 保留原配置，关闭内嵌监听 | 仅使用配置文件中的上游 |
| `-mock-addr 127.0.0.1:0` | 分配空闲端口，仅更新该项 | 保留全部真实上游，追加独立的 `local-mock` |

内嵌 Mock 使用空推理密钥和 `mock-gpt`。管理存储一次写入完整上游列表，保留真实上游的环境变量引用。重载时按当前进程环境重新解析。真实模型推理可能产生费用。

## 使用与统计口径

「模型与上游」页还显示网关累计消耗。该页与「租户与余额」页均可点击「刷新厂商余额」发起强制查询。「去官网充值」在新标签页打开厂商页面，网关不会发起支付或变更租户额度。

- 厂商余额反映整个厂商账户，可能由多个应用共享。DeepSeek 多币种优先显示 CNY，其次显示第一项。阿里云使用 `AvailableAmount`，并显示现金与信用额度。阈值按主展示币种计算。
- 网关统计取已落账的 `usage_events`，异步写入可能造成短暂延迟。按 `upstream` 分组，费用按微美元累计，1 USD = 1,000,000 微美元。按费用降序、请求数降序、上游名称升序排列。状态码 200 至 399 算成功。平均 TTFT 以总时长除以请求数，包含零值。统计保留事件的原始归属，包括缓存等特殊值，不做汇率换算或账户余额对账。
- 页面每 5 秒读取路由健康状态和缓存余额，累计用量每分钟自动更新。读缓存不调用厂商。定时探测默认每 5 分钟运行一次，启用轮询时启动后异步首查。`poll_interval: 0s` 关闭定时轮询，仍可手动刷新或通过热更新触发检查。

完整示例见 [gateway.live.example.yaml](../configs/gateway.live.example.yaml)。默认只需 `DEEPSEEK_API_KEY` 和 `DASHSCOPE_API_KEY`。可将以下全局配置加入现有 YAML。

```yaml
upstream_billing:
  poll_interval: 5m
  timeout: 10s
  cache_ttl: 60s
```

`billing_provider` 支持自动识别、`deepseek`、`aliyun_bss` 和 `none`。自动识别只对持有推理密钥的 DeepSeek 子域和 DashScope 的阿里云域名生效。其他地址不会触发外部余额请求。双厂商示例已包含以下两项可选引用。均未设置时展开为空字符串，阿里云余额为 `unconfigured`。仅设置一项时校验失败。成对设置并授权只读操作 `bss:QueryAccountBalance` 后，启动时自动探测两家厂商，结果见控制台和 [指标端点](http://127.0.0.1:9100/metrics)。

```yaml
billing_access_key_id: "${ALIYUN_BSS_ACCESS_KEY_ID:-}"
billing_access_key_secret: "${ALIYUN_BSS_ACCESS_KEY_SECRET:-}"
```

私有控制面和各配置消费端应使用相同的凭据引用。首次写库保留原始环境变量表达式。直接填写字面凭据会原样持久化，推荐使用引用。仅将 `billing_endpoint` 指向受信任的余额接口，生产环境使用 HTTPS。探测禁止跟随重定向，响应体上限 64 KiB。`topup_url` 只允许 HTTP(S) 链接。留空时使用 [DeepSeek 官方充值](https://platform.deepseek.com/top_up) 或 [阿里云官方充值](https://account.aliyun.com/billing/recharge.htm)。

## API 与指标

管理接口沿用 Bearer 鉴权和安全响应头。余额错误只返回固定标识，不返回凭据、签名或原始响应体。

| 方法与路径 | 行为 |
| --- | --- |
| `GET /admin/v1/upstreams` | 返回当前余额快照、监控配置、凭据存在标记及有效充值链接 |
| `PUT /admin/v1/upstreams/{name}` | 完整更新上游。`keep_existing_billing_credentials: true` 保留原 AK/SK。修改权重、阈值或链接可复用原余额，变更探测目标或凭据会失效旧结果 |
| `GET /admin/v1/upstreams/balances` | 读取缓存的 `balances` 与账本累计 `by_upstream` |
| `POST /admin/v1/upstreams/balances/refresh` | 忽略缓存时效，相同上游的并发调用共享一次探测，返回最新余额与累计用量 |
| `GET /admin/v1/usage/stats?upstream=deepseek` | 按上游名称筛选，支持与原时间、租户、模型条件组合，作用于汇总、趋势、模型和上游四部分 |

五项 Gauge 均以 `upstream`、`provider` 为标签。只读取本地快照。未配置、不支持或尚未探测的上游不产生时间序列，删除上游后下一次抓取即移除旧序列。

| 指标 | 输出条件与含义 |
| --- | --- |
| `fluxgate_upstream_balance` | 成功且币种非空时输出原币余额，增加 `currency` 标签 |
| `fluxgate_upstream_balance_available` | 成功且可用为 1，不可用或失败为 0 |
| `fluxgate_upstream_low_balance` | 仅成功时输出。不可用、余额不大于零、余额低于正阈值任一成立为 1。余额等于正阈值且可用时为 0 |
| `fluxgate_upstream_balance_scrape_success` | 成功为 1，错误为 0 |
| `fluxgate_upstream_balance_last_check_timestamp_seconds` | 成功或失败的最近一次检查时间，单位为 Unix 秒 |

Prometheus 可用 `fluxgate_upstream_low_balance == 1` 触发低余额告警，另用 `fluxgate_upstream_balance_scrape_success == 0` 识别探测失败。首查前的快照使用 `unconfigured` 与 `not_checked` 提示待探测。

## 验收证据

环境为 Windows amd64、Go 1.27.5、CGO、GCC、protoc 37.1、PostgreSQL 16.16 与 Redis 7.4.11。Docker 引擎未启动，使用独立的本机回环实例，Redis 使用经发布包 SHA-256 校验的 Windows 移植版。Compose 完成静态配置校验。未运行远端 CI。

| 检查项 | 本地结果 |
| --- | --- |
| 格式、静态检查与构建 | `gofmt -l .` 无输出。`go vet ./...`、`go build ./...`、Live 测试编译、Compose 配置校验均退出 0 |
| 竞态与泄漏 | `go test -race -count=1 -cover ./...` 通过。真实 PostgreSQL 和 Redis 均启用。本地按 CI 集成正则筛选，65 个顶层测试通过，无失败、无跳过。`goleak.VerifyNone` 未发现泄漏 |
| M8 专项 | 含 M8.1 的 17 个顶层测试通过，另以 `-race -count=5` 重复通过。固定向量逐项核对 ACS3 规范请求、签名头清单、空载荷散列和完整 Authorization。覆盖千分位、多币种、空余额、阈值恢复、401/403/429/500、超时、重定向、超长响应和错误脱敏 |
| M8.1 启动与重载 | `TestM81AllInOneUpstreams` 覆盖表中三种参数、已有 Mock 位于末尾、首项停用和保留外部 Mock。通过 Admin 核对双厂商地址、模型和凭据标记，切换测试环境变量后重载，核对引用、分配的端口与实际模型接口。`TestM81OptionalBillingCredentials` 验证未设置与成对设置 RAM 凭据时的展开值和原始引用。原有 `TestCommands`、`TestAllInOne`、`TestM7AdminDemo` 均通过 |
| 并发与快照 | 10 路并发强制刷新只产生 1 次模拟请求。未配置和不支持的上游请求数为 0。旧请求不能覆盖轮换后的结果。双上游各一条余额明细的 `BenchmarkM8Snapshots` 三次为 253.3、258.1、294.2 ns/op，每次 448 B、3 次分配。仅衡量进程内快照读取 |
| `TestM8BalanceMonitorAndMetrics` | 通过管理 HTTP 与真实 gRPC 链路，模拟双厂商。验证累计用量与过滤、余额从 15.50 跌至 4.99 时阈值 5 的告警从 0 变 1、失败指标、热删除、鉴权、脱敏、拒绝脚本链接及保留凭据 |
| `TestM8DockerUpstreamBilling` | 隔离 schema 中两次执行全部迁移，验证 `005_m8_upstream_billing.sql` 索引与六项配置、修改权重保留两项引用、关闭原连接池并重建存储后恢复。SQL 与内存统计逐字段完全一致，误差为 0 |
| 兼容性 | 真实 PostgreSQL 和 Redis 下 M3 数据库、限流及网关，M4 进程故障恢复，M6 预扣回收、流中断及批处理限流，M7 管理持久化均通过 |
| 浏览器 | Edge Chromium 159 无头模式连接本机网关和模拟厂商。登录、刷新加载态、余额明细、低余额徽章、充值链接安全属性、编辑后保留凭据、拒绝 `javascript:`、按上游统计表及 390 像素窄屏检查通过，无脚本异常 |
| M8.1 浏览器 | 无头 Edge Chromium 159 连接独立的本机 `allinone`。双厂商实网、模拟低余额、缺少 RAM 凭据三种场景通过。验证租户与上游并行请求、刷新 POST 和探测时间更新、明细、弹窗及 390 像素窄屏。两处共四个链接均核对目标地址、`target="_blank"` 和 `rel="noopener noreferrer"`，实际点击后检查新页面无 opener 和来源信息。测试在本地拦截收银台导航，未付款。控制台无 JS 错误，脚本和样式响应均带 UTF-8 字符集 |
| M8.1 真实厂商 | `TestLiveDeepSeekBalance` 和 `TestLiveAliyunBSSBalance` 均通过，核对成功状态、探测时间、币种及主余额与明细的一致性。网关启动后两项余额自动出现在管理接口和控制台，`/metrics` 按上游输出全部五类指标。仅查询余额，未发起真实推理 |
| 仓库卫生 | Go 模块、构建和临时缓存均使用仓库外指定目录。默认用户目录未新建 Go 缓存。临时实例与测试产物清理后检查差异，无本机路径、真实密钥或二进制产物。`go.mod` 和 `go.sum` 未变更 |

### 覆盖率

下表来自 M8.1 启用 PostgreSQL 和 Redis 的全量竞态回归。除 `cmd/worker` 外均为 `internal/` 下的包。

| 包 | 覆盖率 | 包 | 覆盖率 |
| --- | ---: | --- | ---: |
| adapter | 100.0% | adapter/openai | 96.0% |
| admin | 93.5% | app | 91.0% |
| auth | 98.1% | batch | 95.6% |
| billingprobe | 95.9% | cache | 96.2% |
| circuitbreaker | 100.0% | config | 96.6% |
| control | 96.0% | httpapi | 100.0% |
| ledger | 92.8% | mockllm | 95.3% |
| observability | 95.0% | proxy | 87.7% |
| queue | 96.7% | ratelimit | 98.6% |
| router | 90.8% | upstream | 100.0% |
| webhook | 89.0% | worker | 90.5% |
| cmd/worker | 89.7% | | |

## 复现命令

在 `<repo-root>` 执行以下 PowerShell 命令。将 `<work-dir>` 替换为仓库外测试目录，预先配置 Go 环境和可用的 GCC。设置 `FLUXGATE_TEST_PG_DSN` 与 `FLUXGATE_TEST_REDIS_ADDR` 指向专用 PostgreSQL 16 和 Redis 7 测试实例。旧测试会写入默认 schema。单独运行 M8 时也可用 `FLUXGATE_PG_DSN`，两个 DSN 均为空时数据库用例跳过。

```powershell
$work = '<work-dir>'
$env:CGO_ENABLED = '1'
$env:GOPATH = Join-Path $work 'gopath'
$env:GOCACHE = Join-Path $work 'cache'
$env:GOTMPDIR = Join-Path $work 'tmp'
New-Item -ItemType Directory -Force -Path $env:GOPATH,$env:GOCACHE,$env:GOTMPDIR | Out-Null
gofmt -l .
go vet ./...
go build ./...
go test -tags=live -c -o (Join-Path $work 'live.test.exe') ./tests/live
docker compose -f deploy/docker-compose.full.yml config -q
go test -race -count=1 -cover ./...
go test -race -count=1 -v -run '^(TestM3Docker.*|TestM4DockerChaos|TestM5.*|TestM6.*|TestM7.*|TestM8.*)$' ./tests/integration ./internal/... ./cmd/worker
go test -race -count=5 -run '^TestM8' ./internal/... ./tests/integration
go test -run '^$' -bench '^BenchmarkM8Snapshots$' -benchmem -count=3 ./internal/billingprobe
git diff --check
```

仅查询真实余额时，先在环境中提供相应厂商凭据。下列筛选排除了会发起推理的 Live 测试。

```powershell
go test -tags=live -count=1 -v -run '^TestLive(DeepSeek|AliyunBSS)Balance$' ./tests/live
```
