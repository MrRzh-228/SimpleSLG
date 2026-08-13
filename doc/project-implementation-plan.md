# Erlang/OTP 29 分布式 SLG 服务端实施计划书

## 一、项目目标与交付基线

基于 Erlang/OTP 29 和 rebar3，交付一个可运行、可恢复、可扩展的 SLG 服务端 MVP。架构采用参考文章中的“第三阶段分布式 + 世界地图分区”模式：网关、玩家逻辑、地图分区、持久化任务调度分别部署为独立 BEAM 节点，节点之间通过 Erlang Distribution 通信。[参考架构文章](https://plumephp.com/game-server-in-action-123/)

MVP 必须完成：

- 账号注册、登录、JWT 刷新及单账号顶号。
- 每账号在每世界创建一个角色，首版提供一个默认世界。
- 256×256 世界地图，划分为 64 个 32×32 逻辑分区。
- 玩家部队四方向 A* 行军，支持跨分区到达。
- 主城建筑升级及世界地图要塞建造。
- 木材、石料、铁矿、粮食四种资源的离线产出。
- 建筑、行军等持久化异步任务的宕机恢复。
- MySQL 权威持久化、Redis 加速、ETS 节点本地缓存。
- 单机多节点 Docker Compose 部署，目标支撑 1,000 在线、200 指令/秒和 100,000 个未完成任务。

不纳入 MVP：战斗、征兵、武将、联盟、聊天、领地扩张战、赛季、跨服、动态扩缩容、Kubernetes 和正式跨机房部署。

## 二、技术架构与接口设计

### 2.1 工程和运行单元

采用 rebar3 umbrella 工程，所有编译、测试、发布均通过 rebar3 执行。

应用职责：

| OTP Application | 职责 |
|---|---|
| `slg_core` | 公共类型、ID、时间、配置、错误、跨节点调用封装 |
| `slg_protocol` | Protobuf 定义、gpb 生成代码、协议编解码 |
| `slg_gateway` | Cowboy HTTP/WS、鉴权、限流、连接与顶号管理 |
| `slg_account` | 账号、密码、JWT、刷新令牌、注册流程 |
| `slg_player` | 在线角色进程、资源、城市建筑、部队状态 |
| `slg_world` | 地图分区、地块、世界建筑、寻路、跨分区行军 |
| `slg_scheduler` | MySQL 权威任务、Redis ZSet、任务领取与执行 |
| `slg_store` | MySQL/Redis 连接、事务、迁移、Repository、Outbox |

生成以下 relx release：

- `slg_gateway_release`
- `slg_logic_release`
- `slg_world_release`
- `slg_scheduler_release`
- `slg_all_release`，仅用于本地开发和单节点冒烟测试

验收环境固定运行：1 个 gateway、2 个 logic、2 个 world、2 个 scheduler、1 个 MySQL、1 个 Redis。节点在私有 Compose 网络内通过固定 EPMD 和 distribution 端口通信，共享 Cookie Secret。

节点连接使用静态/DNS seed，服务类型发现使用 OTP `pg`。各 application 以受监督根进程加入命名服务组，Gateway 不依赖节点名前缀判断服务类型。`pg` 只负责临时服务成员发现，不保存分区归属等权威状态，因为其成员关系本身不持久化。[OTP 29 pg 文档](https://www.erlang.org/docs/29/apps/kernel/pg.html)

### 2.2 技术栈

锁定以下初始依赖，并提交 `rebar.lock`：

- Erlang/OTP 29、rebar3 3.27+
- Cowboy 2.18.0：[Hex](https://hex.pm/packages/cowboy)
- gpb 5.0.0：[Hex](https://hex.pm/packages/gpb)
- mysql-otp 1.9.0：[Hex](https://hex.pm/packages/mysql)
- eredis 1.7.1：[Hex](https://hex.pm/packages/eredis)
- JOSE 1.11.12：[Hex](https://hex.pm/packages/jose)
- bcrypt 1.2.2：[Hex](https://hex.pm/packages/bcrypt)
- Prometheus 6.1.2：[Hex](https://hex.pm/packages/prometheus)
- PropEr 1.5.0，仅测试环境：[Hex](https://hex.pm/packages/proper)
- JSON 使用 OTP 29 内置 `json` 模块：[官方文档](https://www.erlang.org/doc/apps/stdlib/json.html)
- MySQL 8.4.10 LTS：[官方发行说明](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/)
- Redis 8.2.8，使用官方镜像并在正式商用前完成许可证审核：[版本支持策略](https://redis.io/docs/latest/operate/oss_and_stack/install/version-mgmt/)

每类业务节点默认维护 4 个 MySQL 连接、2 个 Redis 连接，均由 supervisor 管理并允许配置覆盖。该默认值控制单机七节点开发拓扑的总连接数；性能验收前根据压测结果显式调优，不把更大的生产连接数硬编码为开发默认值。

### 2.3 进程与数据流

每个在线角色对应一个受监督的 `gen_server`：

```text
HTTP/WS Gateway
      │
      ├── rendezvous hash(player_id) ──> Logic Node / Player Process
      │
      └── coordinate route ────────────> World Partition Process
                                              │
                                      Scheduler / Persistent Task
                                              │
                                      MySQL + Redis ZSet
```

核心规则：

- MySQL 是账号、角色、地块、建筑、行军和任务的唯一权威数据源。
- Redis 只保存令牌缓存、路由缓存、分布式互斥辅助信息和任务 ZSet。
- ETS 只保存连接、进程定位和热点只读数据，节点重启后必须能够重建。
- 在线角色进程恢复时从 MySQL 加载快照，并执行一次资源惰性结算。
- 玩家路由使用 rendezvous hashing；逻辑节点宕机后，角色可在另一节点恢复。
- 关键写操作均携带 `command_id`，任务执行携带 `task_id`，数据库唯一约束保证幂等。
- 事务内业务变更同时写入 `outbox_events`；MVP 不引入 Kafka，但保留未来消息总线适配边界。

### 2.4 地图分区与租约

地图坐标范围为 `0..255`，分区坐标计算：

```erlang
PartitionX = X div 32,
PartitionY = Y div 32,
PartitionId = {WorldId, PartitionX, PartitionY}.
```

每个分区由独立 `gen_server` 管理。分区所有权保存在 MySQL：

- `owner_node_id`
- `epoch`
- `lease_until`
- `version`

租约策略：

- 每 5 秒续约一次，租期 15 秒。
- 领取和续约均使用 MySQL 数据库时间。
- 新所有者原子领取租约时递增 `epoch`。
- 所有地块写操作必须携带当前 `epoch`。
- 失去租约或无法在到期前完成续约时，分区立即停止接受写操作。
- Redis 缓存分区路由；遇到 `not_owner` 时刷新路由并以原 `command_id` 重试一次。
- 旧所有者即使恢复，也会因 epoch 过期而被数据库拒绝写入。

初始地图使用确定性种子生成：

- 平原：移动成本 1。
- 森林：移动成本 2。
- 山地、水域：不可通行。
- 每个角色出生时获得以主城为中心的 3×3 初始领地。
- 世界建筑首版只有 `fort`，只能建在己方、空闲、可通行地块。

### 2.5 行军与建筑

部队行军：

- 使用四方向 A*，设定最大搜索节点数和最大路径长度，超限返回 `path_too_complex`。
- 发起行军时验证部队空闲、起点归属、目标可通行，并持久化完整路径、开始时间、到达时间和配置版本。
- 客户端根据路径与时间自行插值；服务端不逐格创建定时器。
- 到达由持久化任务触发。
- 跨分区到达使用“目标分区幂等接收—源分区确认完成”协议；重复执行不会产生两支部队。
- MVP 行军不触发战斗、占领或中途拦截。

城市建筑：

- 主城包含木材场、采石场、炼铁场、农田和仓库固定槽位。
- 出生时均为 1 级；MVP 支持升级，不支持拆除和自由摆放。
- 每座城市只有一个建造队列。
- 升级开始时结算资源、检查并扣费，然后创建持久化任务。
- 完成时更新建筑等级、产量或容量，并再次结算资源，避免新旧产量区间混淆。

世界要塞：

- 只能建在初始领地内的己方空地。
- 同一地块具有唯一占用约束。
- 建造开始扣费并创建任务；完成后生成 `world_building`。
- 并发请求和任务重放必须只产生一个要塞。

### 2.6 资源模型

资源均使用整数单位，禁止浮点累计。每种资源保存：

- `amount`
- `capacity`
- `rate_per_second`
- `settled_at`
- `version`

惰性结算公式：

```text
new_amount = min(capacity,
                 amount + rate_per_second × elapsed_seconds)
```

资源消费、产量变化、容量变化、登录加载、查询快照前必须先结算。写入采用事务和乐观版本检查，资源不足返回确定性业务错误。

数值配置使用随 release 发布的版本化 JSON，在节点启动时完成 Schema 和语义校验，随后写入 `persistent_term`。配置变更需要重启节点，MVP 不实现热更新。

### 2.7 HTTP 与 WebSocket 接口

HTTP 使用 JSON：

| 方法 | 路径 | 行为 | 交付阶段 |
|---|---|---|---|
| POST | `/v1/accounts/register` | 第 4 周创建账号凭证；第 5 周扩展为默认世界角色及初始化注册 Saga | 第 4～5 周 |
| POST | `/v1/sessions` | 密码登录，返回访问令牌和刷新令牌；角色摘要在角色切片完成后追加 | 第 4～5 周 |
| POST | `/v1/sessions/refresh` | 幂等轮换刷新令牌 | 第 4 周 |
| DELETE | `/v1/sessions/current` | 幂等注销并撤销指定刷新令牌 | 第 4 周 |
| GET | `/v1/registrations/{id}` | 查询并幂等恢复异常中断后的注册初始化状态 | 第 5 周 |
| GET | `/health/live` | Gateway 进程与监听器存活检查 | 第 4 周 |
| GET | `/health/ready` | 至少一个账号服务及其 bcrypt、MySQL、Redis 依赖就绪检查 | 第 4 周 |
| GET | `/metrics` | 暴露本节点 Prometheus 文本指标 | 第 4 周建立端点，后续阶段持续补充指标 |

`/v1/account/register`、`/v1/account/login`、`/v1/account/refresh` 和 `/health` 仅作为早期客户端兼容别名保留；新客户端、测试和文档统一使用上表 canonical 路径。兼容别名不得承载 canonical 接口没有的语义。

注册、登录、刷新和注销请求体都要求稳定 `command_id`，HTTP 不再维护一套含义重复的 `Idempotency-Key`。第 5 周扩展后的注册流程使用持久化 Saga：账号创建、出生地预留、角色/城市/资源初始化分别可重试；状态查询会主动推进中间态，不可重试错误持久化为 `failed` 和稳定错误码，重复请求返回同一结果。

认证策略：

- bcrypt 默认 cost 12，第一周在目标 Linux 镜像内进行耗时基准测试。
- Access JWT 有效期 15 分钟。
- Refresh Token 为 256 位不透明值，有效期 30 天；登录和轮换通过服务端密钥、`command_id` 与账号/旧令牌摘要分域 HMAC 派生，以便跨节点幂等重建丢失响应。
- 数据库只保存 Refresh Token 的 SHA-256 摘要。
- 每次刷新均撤销旧令牌并签发新令牌。
- 同一角色新的 WebSocket 认证成功后，旧连接收到 `SessionReplaced` 并关闭。

WebSocket 地址为 `/v1/game/ws`，只接受二进制 Protobuf。连接建立后 5 秒内必须发送认证帧，令牌不得放入 URL 查询参数。

公共协议使用一个方向无关的版本化 `Envelope`。请求与响应通过 `message_type` 区分，避免复制两套相同信封字段；字段号发布后遵循相同的兼容规则：

```protobuf
message Envelope {
  uint32 schema_version = 1;
  string message_type = 2;
  string correlation_id = 3;
  string command_id = 4;
  uint64 actor_id = 5;
  bytes payload = 6;
  uint64 sent_at_ms = 7;
}
```

首版命令：

- `Authenticate`
- `GetPlayerSnapshot`
- `GetMapView`
- `StartMarch`
- `StartCityBuild`
- `StartWorldBuild`
- `GetTaskStatus`

首版事件：

- `ResourceChanged`
- `BuildingChanged`
- `MarchChanged`
- `TileChanged`
- `TaskChanged`
- `SessionReplaced`

事件名称进入 Protobuf 契约不等于对应阶段已经具备 durable WebSocket delivery。第 1～12 周的领域
切片至少保证命令响应、MySQL 权威状态和 transactional outbox；第 13 周集成阶段统一补齐 outbox
到在线连接的投递、断线后的查询/补推恢复和可观测性。内存 mailbox 或 `pg` 发送成功不作为可靠
消费 ACK，也不得反向替代 MySQL outbox。

错误类别固定为：`validation`、`unauthenticated`、`forbidden`、`conflict`、`not_owner`、`retryable`、`internal`。

### 2.8 数据模型

MySQL 使用 `BIGINT UNSIGNED` 实体 ID、UTC `DATETIME(6)`、显式 `version` 字段和 InnoDB。

主要表：

- `accounts`
- `refresh_tokens`
- `worlds`
- `players`
- `registration_sagas`
- `cities`
- `player_resources`
- `city_buildings`
- `troops`
- `marches`
- `tiles`
- `world_buildings`
- `partition_leases`
- `tasks`
- `processed_commands`
- `outbox_events`
- `schema_migrations`

关键约束：

- `players(account_id, world_id)` 唯一。
- 角色名称按世界标准化后唯一。
- `tiles(world_id, x, y)` 唯一。
- `world_buildings(world_id, x, y)` 唯一。
- `processed_commands.command_id` 全局唯一；`owner_id` 记录命令所属账号。注册阶段尚无 actor，因此不使用可空 actor 的复合唯一键。
- 任务包含状态、截止时间、领取者、领取租约、重试次数、JSON payload 和 `payload_version`。

迁移由 `slg_store` 提供的 rebar3/启动前命令执行，使用 MySQL advisory lock 和 `schema_migrations`。业务节点不得并发自动迁移数据库。

### 2.9 持久化调度器

MySQL `tasks` 是任务权威数据；Redis Sorted Set 以 `deadline` 为 score，仅作为到期扫描加速器。

任务状态机：

```text
pending -> running -> succeeded
                    -> pending（可重试）
                    -> failed（达到上限）
```

执行规则：

- 调度精度为 1 秒。
- 调度器每轮有界扫描 MySQL 到期任务并合并 Redis 候选，再通过 MySQL 原子领取租约。
- Redis 丢失时按 MySQL 到期时间窗口自愈 ZSet；Redis 不能决定任务是否被发现。
- 调度器在业务提交前后宕机，恢复后允许重复执行，但业务效果必须幂等。
- 重试采用有上限的指数退避，最多 10 次；超过后进入 `failed` 并产生告警。
- 任务积压、最老到期延迟和失败量必须暴露为指标。

## 三、实施阶段与工期

按一名开发者安排 14 周计划，额外保留 2 周风险缓冲，不用于新增功能。

### 3.1 构建、打包、部署与发布策略

构建和发布不作为同一个阶段处理：

- **构建（Build）** 从第 1 周建立并贯穿全部开发周期，包括依赖解析、代码生成、编译和自动化测试；不能推迟到功能开发结束后集中处理。
- **打包（Package）** 在第 1 周建立最小 relx release、基础 Linux 开发镜像和 Compose 拓扑骨架，用于尽早验证 OTP 29、NIF、应用启动顺序及节点互联。此时只要求可重复生成和可启动，不视为可交付的生产版本。
- **部署验证（Deploy Verification）** 随功能纵向切片持续扩充。开发阶段从上一已验证 migration 版本的只读基线 schema 克隆隔离库，只应用并验证本阶段新增 migration；不再每阶段从空库重复执行 001～最新。存储 adapter 变化仍通过隔离真实依赖 CT 验证。只有 release 组装、运行时配置、应用启动顺序或节点拓扑发生变化时，才执行对应 release 和 Compose 冒烟测试。
- **正式发布（Release）** 放在第 14 周，包括版本冻结、生产镜像、配置与 Secret 清单、migration 执行顺序、升级/回滚、冷启动、滚动重启、运维文档和验收报告。这里的回滚指 release 与配置回退；数据库 migration 仍只向前，不执行 down migration。数据库恢复依赖兼容窗口、备份恢复或新增修复 migration；若新版本已写入旧版本无法识别的数据，必须明确标记为不可直接应用回滚。

因此，第 1 周解决“工程能否被可靠构建和启动”，第 14 周解决“完整 MVP 能否被安全、可重复地交付和运维”；两者目标不同，不重复实施。

| 周期 | 交付内容 | 完成门槛 |
|---|---|---|
| 第 1 周 | rebar3 umbrella、OTP 应用骨架、依赖兼容性验证、最小 relx release、基础 Linux 开发镜像、Compose 拓扑骨架、ADR | OTP 29 下可重复 compile；最小 release 和镜像可启动；节点互联成功；明确不作为生产发布物 |
| 第 2–3 周 | 配置系统、MySQL/Redis 连接、迁移器、Repository、Outbox、日志指标基础 | 数据库迁移和故障重连 CT 通过 |
| 第 4 周 | Cowboy HTTP/WS、Protobuf envelope、JWT/bcrypt、刷新令牌、注销、live/ready/metrics | 注册、登录、刷新、注销和二进制 WS 认证通过 |
| 第 5 周 | 注册 Saga、角色进程、角色恢复、顶号、角色快照 | 中途宕机后可继续完成注册 |
| 第 6 周 | 四资源模型、离线结算、容量和产量配置 | 时钟边界、重复加载、资源不足测试通过 |
| 第 7 周 | MySQL 任务表、Redis ZSet、任务领取、重试恢复、Outbox 发布与重试 worker | Redis 清空及 scheduler 重启不丢任务，Outbox 可恢复发布 |
| 第 8 周 | 城市建筑队列、资源扣费、建筑完成任务 | 重复命令和重复完成不重复扣费/升级 |
| 第 9 周 | 地图生成、64 分区、视野查询、分区进程 | 坐标路由和边界查询全部通过 |
| 第 10 周 | MySQL 分区租约、epoch fencing、路由缓存 | 双节点争抢时只有一个合法写入者 |
| 第 11 周 | 世界要塞、地块占用与完成任务 | 并发建造只产生一个建筑 |
| 第 12 周 | A*、单分区行军、跨分区到达协议 | 重放和节点故障下部队只到达一次 |
| 第 13 周 | 全系统集成、清理各阶段 Review 后续事项、分布式故障 CT、性能压测、邮箱和慢任务治理、候选版本演练 | 影响候选发布的遗留 P2/P3 已关闭或有明确接受结论；达到容量及恢复指标；候选版本完成冷启动、节点重启和依赖故障演练 |
| 第 14 周 | 版本冻结、生产 relx releases、生产 Docker 镜像、配置与 Secret 清单、migration 发布顺序、升级/回滚演练、运维手册、接口文档、验收报告 | 全量质量门禁通过；完整 Compose 冷启动和冒烟通过；升级、回滚及滚动重启可复现 |
| 第 15–16 周 | 依赖、NIF、性能或分布式缺陷缓冲 | 不扩大 MVP 范围 |

从第 12 周起使用两级完成定义；该定义不追溯改变第 1～11 周已经记录的结论和门禁证据：

- **阶段功能完成**：本阶段行为门槛、初审修复、唯一复审和阶段稳定态门禁通过；复审新增的非阻塞
  P2/P3 可以记录在阶段文档后提交。
- **候选发布可接受**：影响数据正确性、安全、恢复、容量或运维的 P2/P3 已关闭，或有包含风险、
  影响范围和接受人的明确接受结论。第 13 周以此口径治理遗留事项。

第 12 周保持一个阶段、一次完整初审、一次增量复审和一次本地提交，但按以下内部切片串行推进，
每个切片只运行 compile 与聚焦测试：

1. A* 纯函数、地形成本、不可达、搜索节点和路径长度上限；
2. 单 Partition 行军的权威事务、资源/部队校验、幂等命令和持久 task；
3. 跨 Partition 的目标幂等接收与源确认状态机；
4. owner 接管、旧 epoch、重复 task 与节点中断恢复；
5. Protobuf、Gateway 路由和查询/事件边界。

编码前必须冻结源/目标 owner、交接状态机、ACK/retry、command/task 幂等键、总 timeout、
lease/claim 安全窗口和 mailbox/path/search 上限；MVP 行军仍不触发战斗、占领或中途拦截。

第 13 周固定按“遗留项分类与发布阻塞判断 → 功能集成与全量 CT → 分布式故障恢复 → mailbox/
慢任务与容量治理 → 性能压测 → 候选版本演练”的顺序执行。前一工作包未稳定时不得启动后一项，
尤其不得在代码、配置或依赖仍变化时反复运行 30 分钟压测。第 1～12 周已记录的非阻塞后续项
在此阶段按候选发布口径关闭或接受，不重新推翻其阶段功能完成状态。

截至 2026-08-13，第 1～12 周切片已完成。第 11 周世界要塞已通过并发占用、命令/task 幂等、
最终 lease/claim fencing、Redis task index 恢复、typed task 跨节点投递以及稳定态门禁。第 12
周已完成有界四向 A*、单/跨 Partition 行军、三阶段 lease/claim fencing、task/outbox 幂等与
增量 migration 22～26 验证；真实 world handler 的双 peer 宕机接管和受监督 worker 中断证据
作为第 13 周分布式故障 CT 后续事项保留。
注册与玩家恢复见
[`stage-5-registration-player.md`](stage-5-registration-player.md)，资源惰性结算见
[`stage-6-resource-settlement.md`](stage-6-resource-settlement.md)；第 7 周从持久 deadline task、
Redis 到期索引与恢复扫描开始，不得在玩家进程内创建不可恢复 timer。具体实现见
[`stage-7-scheduler-task-outbox.md`](stage-7-scheduler-task-outbox.md)。第 9 周地图与只读 Partition
投影见 [`stage-9-world-map.md`](stage-9-world-map.md)；第 10 周在此基础上实现 MySQL lease、
epoch fencing 与权威写 owner，不得把现有只读 Partition 进程或 `pg` 成员资格当作写权限。
第 11 周的实现、事务边界、事件交付边界和门禁见
[`stage-11-world-fort.md`](stage-11-world-fort.md)；第 12 周行军状态机、增量 migration 与门禁见
[`stage-12-marching.md`](stage-12-marching.md) 和
[`stage-12-gate-ledger.md`](stage-12-gate-ledger.md)。

## 四、测试、验收与交付

### 4.1 自动化测试

EUnit：

- 坐标与分区换算。
- A* 地形成本、不可达和搜索上限。
- 资源惰性结算与容量截断。
- 配置校验。
- 建筑、行军、任务状态机。
- Token、协议和错误映射。

Common Test 单节点：

- 数据库迁移、回滚和重复执行。
- 注册、登录、刷新、注销和顶号。
- 注册 Saga 中断恢复。
- 角色进程退出后的状态恢复。
- 玩家租约接管递增 epoch，旧 owner 续租和服务请求被 fencing。
- 离线资源结算。
- 城市建筑及世界要塞建造。
- Redis 清空后的任务与路由恢复。

Common Test 分布式：

- world owner 宕机后另一节点领取分区。
- 旧 epoch 写入被拒绝。
- scheduler 在领取前、业务提交前、提交后宕机。
- 相同 `command_id` 和 `task_id` 重放。
- 跨分区行军的 exactly-once 业务效果。
- logic 节点退出后角色在另一节点恢复。
- Redis 暂停、清空、恢复期间 MySQL 状态不丢失。

质量门禁使用 rebar3 官方命令体系，并按变更风险分层执行，避免每个小切片都重复承担完整发布成本：[rebar3 Commands](https://rebar3.org/docs/commands/)

- **日常变更门禁**：执行 `rebar3 compile`、受影响应用的 EUnit/CT 和 `git diff --check`。
- **阶段完成门禁**：在日常门禁基础上，待代码稳定后执行一次完整 `rebar3 eunit`、一次相关 Common Test 和一次 `rebar3 xref`。migration 或存储 adapter 变化使用从上一已验证版本克隆的隔离 schema，只执行新增 migration 的真实 MySQL/Redis 聚焦 CT；只有 release 组装、运行时配置、应用启动顺序或节点拓扑变化时，才额外构建对应 release 并执行 Compose 冒烟。
- **第 13～14 周候选与正式发布门禁**：执行下列全量命令，并从空库执行 001～最新完整 migration 链，完成多节点故障、冷启动、滚动重启、升级与回滚验证。任何未通过或未执行项都必须记录原因，不得以阶段增量验证替代最终验收。

为控制开发阶段的反馈时间和资源消耗，门禁按以下规则执行：

- 开发和 Review 修复循环先运行受影响模块的 EUnit/CT；同一条已通过命令在代码、配置和依赖未变化时不得重复执行。
- 每阶段只执行一次完整差异初审和一次修复后的增量复审。初审中的 P0～P2 在本阶段修复；增量复审只检查原 finding、修复增量和相邻路径，其中 P0/P1 必须修复，新增 P2/P3 记录为后续事项，不启动第三轮 Review。
- 范围冻结时在阶段文档中列出“相关 CT 集合”，精确到 suite 及必要 case。稳定态在最终生产输入上对集合中的每个 suite 完整运行一次；这不等同于仓库完整 `rebar3 ct`。第 13～14 周才按候选/发布范围执行完整 CT。
- 每个阶段文档维护精简门禁账本和唯一复审后续事项，供代理交接和第 13 周集中治理；只记录命令、代码范围、环境、结果及复现入口，不复制完整日志。
- “阶段代码稳定”要求范围冻结、唯一复审结束、复审 P0/P1 已修复、compile 与聚焦测试通过，并且没有代理继续写文件；不满足这些条件时禁止启动完整门禁。
- 完整 EUnit、相关 CT suite 和 xref 在阶段代码稳定后各执行一次。完整门禁失败时先退出稳定态，用最小复现完成修复和聚焦验证；再次稳定后只重跑失败门禁及其依赖门禁。相同失败在输入和环境未变化时不得重跑。
- migration 约束规范化、状态转换和组合边界优先由纯函数 EUnit 覆盖；开发阶段 MySQL CT 只证明新增 migration 的 `information_schema`、DDL、事务、锁和约束执行等数据库特有语义，避免重新验证既有版本或用大量真实数据库 case 穷举纯逻辑组合。
- 维护“已验证 migration 基线版本”。每阶段从该只读基线克隆一个专用隔离 schema/namespace，只应用本阶段新增版本，并在账本记录基线版本、新增范围和 checksum；阶段通过后才能推进基线。基线缺失或 checksum 不可信时先重建一次，禁止借用或修改开发者数据库。
- 一个阶段复用同一 Compose 依赖栈、Linux `REBAR_BASE_DIR`/rebar3 下载缓存和一个隔离 schema，suite 结束统一清理。禁止为每个 case 重启容器、创建空构建目录、重复下载依赖或操作开发者已有数据库。
- 生成的 Protobuf 文件通过 schema、生成命令和一致性检查验证；Review 默认检查 `.proto`、调用层和测试，不重复逐行审阅大段确定性生成代码，除非生成物与源 schema 不一致。
- Windows 优先执行 compile、EUnit、xref 和不依赖 Linux/真实服务语义的纯 Erlang CT，并使用独立 `REBAR_BASE_DIR`。Docker 只承担真实 MySQL/Redis、Linux NIF、release、Compose 拓扑和必须的 Linux 多节点路径。每阶段只做一次环境预检；Docker daemon、Compose 服务、schema/GRANT、时区、具名节点与 cookie 未变化时直接复用结果。

```text
rebar3 compile
rebar3 eunit
rebar3 ct
rebar3 xref
rebar3 dialyzer
rebar3 as prod release -n slg_all_release
git diff --check
```

### 4.2 性能验收

使用 30 分钟稳定性压测：

- 1,000 个并发 WebSocket。
- 200 条游戏指令/秒。
- 100,000 个未完成任务。
- 普通指令服务端响应 p95 ≤ 250ms，p99 ≤ 500ms。
- 到期任务执行延迟 p95 ≤ 1 秒，p99 ≤ 3 秒。
- 排除客户端非法请求后的服务端错误率低于 0.1%。
- 玩家进程邮箱和调度队列无持续无界增长。
- 节点重启、Redis 清空和任务重放不产生资源、建筑、部队重复效果。

### 4.3 可观测性与运维

结构化日志统一包含：

- `correlation_id`
- `command_id`
- `task_id`
- `player_id`
- `world_id`
- `partition_id`
- `epoch`
- `node_id`

Prometheus 至少输出：

- 在线 WS 和在线角色进程数。
- 指令延迟、错误类别、邮箱长度。
- MySQL/Redis 延迟、错误和连接状态。
- 分区 owner、epoch、租约剩余时间和续约失败。
- 任务积压、到期延迟、重试和最终失败。
- A* 搜索节点数和失败原因。

交付物包括：

- 可复现的 rebar3 工程及 `rebar.lock`。
- 数据库迁移和种子数据。
- Protobuf 协议及兼容规则。
- Docker Compose 和 relx releases。
- HTTP/WS 接口说明。
- 架构决策记录、故障恢复手册、压测与验收报告。

## 五、约束、风险与默认决策

- 首版只部署在单台主机的私有容器网络，节点间使用 Cookie 鉴权，不启用 distribution TLS；一旦跨物理主机或暴露分布端口，必须先切换 `inet_tls_dist`。[OTP TLS Distribution](https://www.erlang.org/doc/apps/ssl/ssl_distribution.html)
- 数据库和服务器统一使用 UTC；租约判断使用 MySQL 时间，避免节点时钟漂移产生双 owner。
- `bcrypt` 包含 NIF，第一周必须在最终 Linux 基础镜像中验证 OTP 29 兼容性；Windows 仅作为开发环境。
- gpb 生成代码必须纳入构建流程，不手工修改生成文件；协议字段只能追加，禁止复用已发布字段编号。
- A* 必须设置搜索上限；未来大地图或远距离行军可替换为分层寻路，但不进入 MVP。
- Redis 许可证需在商用发布前由项目方审核；Redis 不合规时只能替换缓存适配器，不改变 MySQL 权威模型。
- 任何 Redis、ETS、单个业务节点或 scheduler 节点丢失都不得导致权威业务数据丢失。
- 计划完成标准是上述功能、恢复和容量指标全部通过；战斗、联盟、赛季等功能不得挤占第 15–16 周缓冲期。
