# SLG Server

基于 Erlang/OTP 29 与 rebar3 的分布式 MMO-SLG 服务端 MVP。仓库采用“Gateway、玩家逻辑、世界分区、持久任务调度”分离的 OTP application 架构；MySQL 保存权威状态，Redis 仅承担缓存、路由提示与到期扫描加速，ETS 仅保存可重建的节点内热状态。

> 当前进度：第 1～13 阶段的 MVP 纵向切片已实现，包含 durable WebSocket event relay、ACK、断线补发和候选故障演练。第 13 阶段原定 30 分钟容量门禁按用户指令缩短为 10 分钟观察，不能视为正式容量验收；生产发布、升级/回滚和该容量门禁仍属于第 14 阶段收口范围。因此本文 Docker 流程仍用于本地集成、开发和人工验收，不是生产发布手册。

## 当前可用能力

- 账号注册、注册 Saga 恢复、密码登录、JWT access token/refresh token 轮换、注销与单账号顶号。
- 每个账号在默认世界创建一个角色、城市、四资源、五个城内建筑槽位和初始部队。
- 木材、石料、铁矿、粮食的惰性离线结算；城内建筑升级及持久化完成任务。
- 256×256 确定性世界地图、64 个 32×32 逻辑 Partition、认证后的地图视野查询。
- MySQL Partition lease、epoch fencing、要塞建造、地块唯一占用和可恢复完成任务。
- 四方向 A* 行军、跨 Partition 到达/源确认状态机，以及 MySQL 权威的行军、建筑、任务状态查询。
- MySQL 权威 deadline task、Redis ZSet 加速、重试恢复及 transactional outbox。
- MySQL 权威 WebSocket delivery、在线定向推送、客户端 ACK、断线重放和单账号顶号 fencing。
- 本地网页测试客户端：注册、登录、WS 鉴权、玩家快照、城建、地图、要塞、行军及状态轮询。

不在 MVP 范围：战斗、征兵、武将、联盟、聊天、领地扩张战、赛季、跨服、动态扩缩容、Kubernetes 和正式跨机房部署。

## 架构与边界

| Application | 职责 |
|---|---|
| `slg_core` | 公共类型、时间、错误、配置、服务发现和跨节点调用基础设施 |
| `slg_protocol` | HTTP/Protobuf 契约、二进制编解码和版本兼容 |
| `slg_gateway` | Cowboy HTTP/WebSocket、鉴权、限流、会话与路由 |
| `slg_account` | 账号、密码、JWT、刷新令牌与注册 Saga |
| `slg_player` | 在线玩家、城市、资源、城内建筑与部队入口 |
| `slg_world` | 地图、Partition、世界建筑、寻路、行军与 lease fencing |
| `slg_scheduler` | 持久任务发现、领取、投递、重试与恢复 |
| `slg_store` | MySQL/Redis adapter、事务、迁移与 outbox |

关键运行不变量：

- 账号、资源、建筑、行军、任务、地块占用和 Partition lease 以 MySQL 为唯一权威。
- 每一个写命令必须携带稳定 `command_id`；响应丢失时用同一 ID 重试，不产生重复业务效果。
- 一个 Partition 只有持有有效 MySQL lease epoch 的 owner 可以写入；最终 SQL 会重复匹配 owner、epoch 和到期时间，旧 owner 被 fencing。
- Redis 或 ETS 丢失不会丢失权威事实；Redis ZSet 和 route hint 可由 MySQL 重建。
- 领域事件先写 transactional outbox。当前尚未承诺 outbox 到浏览器的可靠 relay，客户端通过查询接口观察异步状态。

详细设计与阶段证据位于 [doc/project-implementation-plan.md](doc/project-implementation-plan.md)、[doc/stage-9-world-map.md](doc/stage-9-world-map.md)、[doc/stage-10-partition-lease.md](doc/stage-10-partition-lease.md)、[doc/stage-11-world-fort.md](doc/stage-11-world-fort.md) 和 [doc/stage-12-marching.md](doc/stage-12-marching.md)。

## 环境要求

- Erlang/OTP 29
- rebar3 3.27 或更高版本
- Docker Engine 与 Docker Compose v2（推荐的完整本地拓扑）
- Node.js 24+ 与 npm（仅在使用网页测试客户端时需要）

服务端依赖和 release 一律由 rebar3 管理。`tools/web-test-client` 是独立的开发工具，不进入 Erlang release。

## 接口概览

Gateway 默认只监听 `127.0.0.1:8080`；Compose 中显式改为容器内 `0.0.0.0`，但仍仅把宿主机 loopback 的 `8080` 发布出去。

### HTTP JSON

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/health/live` | Gateway 存活检查 |
| `GET` | `/health/ready` | 账号服务、存储和至少一个已就绪 world 节点检查 |
| `GET` | `/metrics` | Prometheus 文本指标 |
| `POST` | `/v1/accounts/register` | 注册账号并初始化角色 Saga |
| `GET` | `/v1/registrations/{id}` | 查询/恢复注册 Saga |
| `POST` | `/v1/sessions` | 登录，返回 access/refresh token |
| `POST` | `/v1/sessions/refresh` | 轮换 refresh token |
| `DELETE` | `/v1/sessions/current` | 撤销指定 refresh token |
| `GET` | `/v1/game/ws` | 升级到认证后的二进制 Protobuf WebSocket |

HTTP 写请求使用 `application/json`，并在 body 中提供 `command_id`。建议调用方同时设置 `X-Correlation-ID`；响应统一包含 `schema_version`、`correlation_id`、`ok`、`data` 或稳定的 `error.code/retryable`。密码、token、Cookie、数据库连接串不得写入日志。

### WebSocket Protobuf

WebSocket 只接受二进制 `Envelope`，连接建立后必须在 5 秒内发送 `ws.auth.request.v1`。认证成功后可使用：

- `player.snapshot.request.v1`
- `city.building.upgrade.request.v1`
- `map.view.request.v1`
- `world.build.start.request.v1`
- `world.march.start.request.v1`
- `world.build.status.request.v1`
- `world.march.status.request.v1`
- `world.task.status.request.v1`

字段定义以 [apps/slg_protocol/priv/proto/slg_protocol_v1.proto](apps/slg_protocol/priv/proto/slg_protocol_v1.proto) 为准。已发布字段号不可复用；修改 schema 后执行：

```powershell
escript tools/generate_protocol.escript
```

`TileChanged`、`TaskChanged`、`MarchChanged` 是已冻结的兼容事件契约，但当前没有面向客户端的 durable relay 或离线补推。不要把它们当作已交付的实时通知。

## 推荐：Docker Compose 完整本地部署

这是本仓库最完整、最接近目标拓扑的本地运行方式。它会启动：

- `mysql`、`redis`；
- 一次性 `migrate` job；
- 1 个 `gateway`、2 个 `logic`、2 个 `world`、2 个 `scheduler` 节点；
- 私有 Docker 网络 `slg-private`。仅 Gateway 的 `127.0.0.1:8080` 对宿主机开放，MySQL 与 Redis 不发布宿主机端口。

### 1. 配置开发 Secret

在仓库根目录复制模板：

```powershell
Copy-Item .env.example .env
```

编辑 `.env`，至少替换以下开发环境占位值：

```dotenv
SLG_COOKIE=<长随机 Cookie，所有 BEAM 节点必须相同>
SLG_MYSQL_PASSWORD=<开发数据库密码>
SLG_MYSQL_ROOT_PASSWORD=<MySQL root 开发密码>
SLG_JWT_SECRET=<至少 32 字节的随机 Secret>
SLG_BCRYPT_LOG_ROUNDS=12
SLG_HTTP_BIND=0.0.0.0
```

`.env` 已被 Git 忽略。不要提交 Secret，也不要在 issue、日志或截图中暴露它们。

### 2. 构建并启动

```powershell
docker compose up --build -d
docker compose ps
docker compose logs migrate
```

`migrate` 使用 MySQL advisory lock 顺序执行当前 migration（001～026）；其他业务节点仅在它成功退出后启动。重复执行是安全的：已验证的 migration 不会再次改变 schema。若 `migrate` 失败，先阅读其日志并修正连接/Secret/DDL 问题，不要手动篡改 `schema_migrations`。

### 3. 等待就绪并检查拓扑

```powershell
Invoke-RestMethod http://127.0.0.1:8080/health/live
Invoke-RestMethod http://127.0.0.1:8080/health/ready
docker compose logs --tail 100 gateway logic-a world-a scheduler-a
```

`/health/live` 为 `200` 只表示 Gateway 监听正常；`/health/ready` 返回 `200` 后再开始游戏操作。若 ready 为 `503`，优先检查 `migrate`、`world-a/world-b`、`logic-a/logic-b`、MySQL 和 Redis 的日志。

### 4. 使用网页测试客户端（可选）

保持 Compose 运行，在另一个 PowerShell 窗口执行：

```powershell
Set-Location tools/web-test-client
npm install
npm run dev
```

打开 `http://127.0.0.1:5173`。开发服务器会把 `/v1`、`/health` 和 WebSocket upgrade 代理到 `http://127.0.0.1:8080`，不需要修改服务端 CORS。推荐人工冒烟顺序：

```text
注册 → 登录/WS 鉴权 → 玩家快照 → 城建升级 → 地图查询 →
世界要塞建造与状态查询 → 行军与状态查询 → 退出/重新登录后再次查询
```

客户端详细说明见 [tools/web-test-client/README.md](tools/web-test-client/README.md)。

### 5. 停止、重启与数据保留

```powershell
docker compose down
```

上面的命令会停止容器，但保留 `slg-mysql-data` named volume，适用于日常重启。只有确认不再需要本地 MySQL 数据时才执行下面的破坏性清理：

```powershell
docker compose down -v
```

调试私有依赖请使用容器内命令，而不是临时将数据库端口暴露到所有网络接口：

```powershell
docker compose exec mysql mysql -uslg -p slg
docker compose exec redis redis-cli ping
```

## 本机 Erlang 开发运行

此方式适用于调试单个 all-in-one 节点，不替代上面的多节点 Compose 验收。需要先在宿主机提供可访问的 MySQL 8.4 与 Redis 8.2；默认地址分别为 `127.0.0.1:3306` 与 `127.0.0.1:6379`。请使用专用开发数据库，切勿指向生产数据库。

### 1. 编译并设置运行环境

```powershell
rebar3 compile

$env:SLG_STORE_ENABLED = 'true'
$env:SLG_MYSQL_HOST = '127.0.0.1'
$env:SLG_MYSQL_PORT = '3306'
$env:SLG_MYSQL_DATABASE = 'slg'
$env:SLG_MYSQL_USER = 'slg'
$env:SLG_MYSQL_PASSWORD = '<本地开发密码>'
$env:SLG_REDIS_HOST = '127.0.0.1'
$env:SLG_REDIS_PORT = '6379'
$env:SLG_COOKIE = '<长随机 Cookie>'
$env:SLG_JWT_SECRET = '<至少 32 字节的随机 Secret>'
$env:SLG_BCRYPT_LOG_ROUNDS = '12'
$env:SLG_HTTP_BIND = '127.0.0.1'
$env:SLG_HTTP_PORT = '8080'
$env:SLG_NODE_BASENAME = 'slg_local'
$env:SLG_APPS = 'slg_gateway,slg_account,slg_player,slg_world,slg_scheduler'
```

如需指定同机多节点 seed，可额外设置 `SLG_CLUSTER_SEEDS` 为逗号分隔的 `name@host`；all-in-one 调试可以不设置。

### 2. 执行 migration

以下命令只启动 `slg_store` 并在完成后退出。PowerShell 会把所有应用 ebin 目录作为 Erlang code path 传入：

```powershell
$ebins = Get-ChildItem _build/default/lib -Directory | ForEach-Object { Join-Path $_.FullName 'ebin' }
erl -noshell -sname slg_migrate_local -setcookie $env:SLG_COOKIE -pa $ebins -s slg_store_migration run
```

成功时进程以退出码 `0` 结束。migration 只向前演进；不要修改旧 SQL 文件、删除迁移记录或对已有数据执行 down migration。

### 3. 启动单节点服务

在同一终端（保留上一步环境变量）运行：

```powershell
$ebins = Get-ChildItem _build/default/lib -Directory | ForEach-Object { Join-Path $_.FullName 'ebin' }
erl -noshell -sname $env:SLG_NODE_BASENAME -setcookie $env:SLG_COOKIE -pa $ebins -s slg_core_boot start
```

该终端会保持前台运行。另开一个终端验证：

```powershell
Invoke-RestMethod http://127.0.0.1:8080/health/ready
```

按 `Ctrl+C` 后输入 `a` 终止 Erlang 节点。要运行完整多节点、网络隔离和 migration gate，请使用 Compose，而不是在本机手工拼装多个 `erl` 进程。

## relx all-in-one release（本地冒烟）

release 仍是开发/验证产物，不是当前生产交付物。可在完成上节的依赖配置与 migration 后构建：

```powershell
rebar3 as prod release -n slg_all_release
& .\_build\prod\rel\slg_all_release\bin\slg_all_release foreground
```

其他按职责拆分的 release 为：`slg_gateway_release`、`slg_logic_release`、`slg_world_release`、`slg_scheduler_release`。这些 release 的 Secret、存储地址、Cookie 和节点 seed 需要由部署环境显式传入；当前没有生产升级/回滚或滚动发布流程。

## 开发与质量检查

日常开发只运行受影响范围的检查；范围冻结后再执行完整门禁。常用命令：

```powershell
rebar3 compile
rebar3 eunit
rebar3 ct
rebar3 xref
rebar3 dialyzer
rebar3 as prod release -n slg_all_release
git diff --check
```

真实 MySQL/Redis Common Test 只在显式设置 `SLG_REAL_DB_TESTS=true` 时运行。涉及 Stage 10～12 的真实 suite 必须使用从已验证基线克隆的隔离 schema，并让对应 `SLG_STAGE10_SCHEMA`、`SLG_STAGE11_SCHEMA` 或 `SLG_STAGE12_SCHEMA` 与 `SLG_MYSQL_DATABASE` 相同；不要把它们指向日常开发数据库。

Windows 受限沙箱中若 rebar3 在启动阶段报 `inet_gethost ... einval`，通常是沙箱同时注入了大小写重复的代理环境变量，并非 Erlang 安装目录损坏。请在正常终端运行，或仅对当前 PowerShell 进程清除重复代理变量后重试；不要删除 Erlang 安装文件。

## 工程结构

```text
apps/                     rebar3 umbrella 下的 OTP applications
apps/slg_protocol/priv/   Protobuf schema
apps/slg_store/priv/      前向 MySQL migrations
config/                   共享 runtime 配置
ops/docker/               开发 Docker 镜像与 entrypoint
doc/                      架构、阶段设计与门禁账本
tools/generate_protocol.escript
tools/web-test-client/    独立的浏览器测试工具
docker-compose.yml        本地多节点拓扑
```

## 已知边界与下一阶段

- 当前 outbox 能可靠保存领域事件，但没有浏览器侧 durable ACK、游标、断线补发或实时 relay。
- 生产镜像、正式 Secret 管理、备份恢复、升级/回滚、滚动重启、容量压测和完整部署验收尚未完成。
- 不要依赖 Redis/ETS 保持账号、资源、建筑、行军、任务或 Partition owner 的权威状态。

下一阶段应在不扩大 MVP 范围的前提下，完成遗留一致性/故障恢复验证、relay 可行性与发布候选演练；详见 [doc/project-implementation-plan.md](doc/project-implementation-plan.md)。
