# 第 13 周：候选发布账本与分布式契约冻结

本文按时间顺序记录第 13 周从内部切片 0 到候选验证的完整过程，基线为 `dac9bf3`。
前文保留各切片当时的“尚未验证”状态，最终结论以文末“最终候选结论”为准；历史证据不会
被改写为本阶段候选门禁。

## 阶段成功条件

- 影响数据正确性、安全、恢复、容量或运维的遗留 P2/P3 已关闭，或记录风险、影响范围和接受人。
- durable outbox 到在线 WebSocket、断线补推及 ACK/重试链路有真实 MySQL/Redis 与二进制
  Protobuf CT 证据；内存 mailbox、`pg` 或 socket write 不作为持久 ACK。
- 分布式 CT 覆盖真实 world handler 的 owner 宕机/更高 epoch 接管、admission ACK 后 worker
  中断、重复 command/task/event、Redis 暂停/清空以及 gateway 断线重连，并断言 MySQL、claim、
  lease、outbox/delivery 和客户端结果。
- 邮箱、慢任务和候选容量指标达到计划阈值；范围稳定后才执行一次全量候选门禁、30 分钟压测、
  冷启动、节点重启和依赖故障演练。任何失败或未执行项保留准确复现入口。

本切片成功只表示上述范围、分类和契约已冻结；不表示这些成功条件已经通过。

## 明确不做

- 不实现战斗、联盟、赛季、跨服、付费、领地扩张、行军拦截或新平衡数值。
- 不改变 64 Partition 坐标映射、MySQL 权威、Partition epoch fencing 或 task claim 语义。
- 不把 Redis、ETS、`global`、`pg`、PID、socket 成功或进程内游标升级为权威事实。
- 本切片不修改协议、migration、production/test 代码，不启动完整门禁、压测或候选演练。

## 遗留 P2/P3 的候选发布分类

| 来源 | 遗留项 | 候选分类 | 关闭/接受条件 |
|---|---|---|---|
| Stage 10 P2 | Redis route TTL 未进一步计入连接池 checkout 等待 | 需明确接受；若压测中造成持续错误路由、重试放大或恢复/容量指标超限则转为阻塞 | 用指标证明最终 MySQL fence 始终拒绝旧 owner，且 hint 老化不破坏容量目标；否则修复后聚焦回归 |
| Stage 10 P2 | 稳定公开 route 类型与节点内 `observed_at_ms` result 尚未拆分 | 非阻塞维护项 | 确认字段不持久化、不跨节点、不进入公开 facade；若边界被新增 relay 使用则先拆分 |
| Stage 11 P2 | 真实 `slg_world_build_task_handler` 双 peer owner 宕机/接管证据缺失 | 候选发布阻塞 | 真实 handler + MySQL lease CT 通过，证明旧 epoch 不可提交且效果/事件恰好一次；或由明确接受人书面接受恢复风险 |
| Stage 11 P3 | completion 锁等待 case 使用固定短等待，未用确定性屏障 | 候选证据阻塞 | 改为“已进入最终 DML”的确定性屏障；禁止以 `timer:sleep/1` 的偶然通过作为 fencing 证据 |
| Stage 12 P2 | admission ACK 后受监督 march worker 中断的生命周期证据缺失 | 候选发布阻塞 | 双 peer CT 覆盖 arrival 与 source-confirm，在 claim/lease 接管及重放后 troop 只有一个位置、效果和 outbox 不重复 |

## 已知外部证据与环境预检

- Stage 10 已有双 peer 单 owner/接管与旧 epoch fencing；Stage 11 已有 11-case 真实 MySQL suite；
  Stage 12 已有 v21 克隆仅应用 migration 22～26 的增量 suite。这些是历史阶段证据，不替代本阶段
  真实 handler 故障组合、空库 001～最新或完整候选门禁。
- 2026-08-20 只读预检：Windows 上 `rebar3 3.27.0`、Erlang/OTP 29（ERTS 17.0.3）可用；
  本机具名节点 `slg_stage13_preflight@Rzh_Pc` 能以显式 cookie 启动。
- Docker daemon 可访问（Server 29.7.2），Compose 中 MySQL 8.4.10、Redis 8.2.8 及 gateway、
  logic、world、scheduler 容器均存在，但当前全部为 Exited。因未启动依赖，本切片未验证
  health、隔离 schema/GRANT、数据库 UTC、Redis PING、peer 互联或 Compose cookie 一致性；
  后续真实 CT 启动前只预检一次并把结果追加到本账本。
- 本切片未执行 compile、EUnit、CT、xref、Dialyzer、release、migration 或压测，不能声称通过。

## durable outbox 到 WebSocket 的冻结契约

### Owner 与两段持久确认

1. 领域事务仍原子提交权威状态与 `outbox_events`。可推送事件必须携带明确的稳定
   `recipient_player_id`；relay 禁止从 `aggregate_type/aggregate_id` 猜接收者。
2. scheduler outbox owner 使用当前 MySQL `claim_owner/claim_until` 领取事件。durable handler 在
   MySQL 中幂等写入玩家 delivery（唯一键为 `event_id + recipient_player_id`）后，才以原
   `outbox_owner_id` ACK outbox。delivery commit 后 ACK 丢失时，重投只命中同一唯一行。
3. delivery 表是待推送、重连补推和客户端游标的权威；gateway session 仅是当前传输 owner。
   delivery relay 以独立稳定 incarnation 和 MySQL claim 领取，不能以 `global`/`pg` 成员资格
   决定归属。旧 claim 的发送不得删除或确认新 claim 的 delivery。
4. gateway 的有界 admission ACK 只表示认证且 player 匹配的当前连接已接受该稳定 event；socket
   write、Cowboy callback 返回和 mailbox send 均不结束 delivery。客户端回传稳定 delivery
   cursor/event ID 后，服务端才幂等写入最终 ACK；重复 ACK 返回既有结果，不产生领域副作用。

### Retry、deadline 与 lease 安全窗

- outbox 与 delivery 均为 at-least-once；所有重试复用原 `event_id`/delivery ID。无订阅者、无在线
  连接、gateway busy、节点中断、编码/网络暂时失败均保留未确认行并有界退避；永久坏 payload
  隔离并告警，不允许阻塞同一玩家后续事件且不得伪造成功。
- 默认 claim/lease 为 30 秒；一次 outbox batch 或 delivery batch 的**共享 monotonic 总 deadline**
  为 5 秒，默认 batch 32。不得把每个节点、连接或事件的 timeout 串行累加。
- 开始最终持久 ACK 前，剩余 claim 必须大于“共享总 deadline + 单次 store query timeout 5 秒 +
  1 秒 guard”；不足时放弃 ACK，等待同一稳定 ID 接管重放。UTC `DATETIME(6)` 保存跨重启 lease，
  monotonic time 只计算节点内预算。
- 客户端 ACK 不持有 30 秒 MySQL claim 等待；断线或 ACK 超时后 claim 到期重放。客户端按 event ID
  去重；查询权威 snapshot/status 始终可恢复，不依赖客户端曾收到推送。

### 背压、mailbox 与断线

- relay 只经受监督 facade 投递；每批最多 32，节点级最多 64 个 in-flight，每连接最多 32 个未 ACK
  event，单帧继续受 64 KiB 限制。以上均为可校验配置上限，busy 时拒绝 admission 并重试，禁止
  无条件 `Pid ! Event`。
- 监控至少暴露 outbox/delivery backlog、最老未确认年龄、claim 接管、retry/failed、无在线连接、
  admission busy、每连接未 ACK 数和 connection mailbox 长度；持续增长使 readiness 降级并告警。
- 新连接认证成功并完成顶号后，从 MySQL delivery cursor 有界补推；旧连接收到
  `SessionReplaced` 后不得继续领取新 event。发送后、客户端 ACK 前断线时，同一 delivery 在
  新连接重放；没有在线连接不消耗为永久失败，也不影响领域事务成功。

## 分布式故障 CT 冻结集合

- `stage13_outbox_ws_real_SUITE`：delivery commit 后 outbox ACK 前崩溃、outbox/delivery claim
  到期接管、重复 event/ACK、无连接后重连补推、发送后 ACK 前断线、顶号旧连接、mailbox 满、
  Redis 暂停/清空；同时断言 MySQL outbox/delivery、二进制 Protobuf event 与无重复副作用。
- `stage13_world_failure_SUITE`：真实 fort 与 march handler 双 peer；在 admission ACK 后、最终 DML
  前和领域 commit 后 task 标记前终止 worker/node，显式推进 lease/claim 后由更高 epoch 接管；
  重放旧 owner 与原 task，断言旧 epoch 被拒、fort/资源/troop/task/outbox 均最多一次。
- 所有 case 使用唯一 namespace、稳定 command/task/event ID、可注入 clock或显式 DB 到期、确定性
  屏障和有上限 `eventually`；禁止固定 sleep。记录初始拓扑、epoch、权威行、seed、故障点、最后
  观察值和日志目录。真实依赖不可用时明确为未验证，不用模拟结果替代。

## A0：现有接口审计与最小实现边界

### 现状约束

- `slg_store_api` 已公开 outbox enqueue/claim/ACK/retry；`outbox_events` 以唯一 `event_id`、
  `claim_owner/claim_until` 和 `published_at` 保证 at-least-once，但没有明确 WS 接收玩家，也没有
  durable delivery/cursor 表。`aggregate_id` 分别可能是 account、player、building、task 或 march，
  不能安全地当作 `player_id`。
- `slg_scheduler_outbox_worker` 是受监督的 outbox cycle owner，阻塞 I/O 位于 temporary worker；
  当前 `slg_scheduler_bus:publish_event/1` 只从一个无类型 `pg` group 选择 PID 并执行异步 `Pid !`。
  现有真实 CT 只证明 handler 在 ACK 前崩溃后同一 outbox event 可重投，没有 WS、每连接 admission、
  delivery 持久化或 client ACK 证据。outbox cycle 也尚无与 task cycle 对等的共享总 deadline watchdog。
- `slg_gateway_api` 目前只公开 health。连接 PID/顶号定位隐藏在 WS handler 的 `global` 名称中，
  session metrics 只监视连接数量；Gateway supervisor 没有 delivery admission owner，WS state 也没有
  未 ACK delivery 上限。Gateway release 只静态依赖 `slg_core`/`slg_protocol`，不得为 relay 新增
  `slg_store` 或 `slg_scheduler` 静态依赖。
- 已发布 `Envelope` 字段号为 1～7，禁止改变语义。协议已有 `MarchChanged`、`TileChanged`、
  `TaskChanged` payload 与 message type 映射，但没有包含 `delivery_id/event_id` 的 WS delivery 包装，
  没有 client ACK 请求/响应；WS handler 当前也不处理 durable event。现有 64 KiB 帧上限继续适用。

### 架构决定

1. **新增 MySQL delivery 权威。** 从已验证 v26 基线前向新增两个可独立恢复的 migration：
   `027_add_outbox_ws_recipient.sql` 为 outbox 增加可空 `recipient_player_id` 与查询索引；NULL 表示
   非 WS 事件，禁止 relay 猜测 aggregate。`028_create_websocket_deliveries.sql` 新建 delivery 表，
   至少保存稳定 `delivery_id`、`event_id`、`player_id`、event type/payload/version、发生时间、
   `claim_owner/claim_until`、next attempt、attempts、ACK/failed/error，并以
   `(event_id, player_id)` 唯一。027/028 都必须有完整 `information_schema` effect contract，保证
   MySQL DDL 已提交而 migration 账本未记录时可恢复，漂移 schema 不得补记。
2. **outbox 投影与 ACK 原子化。** `slg_store` 新公开 facade 在一个 MySQL transaction 内先幂等
   INSERT delivery，再以原 outbox owner/未过期 claim 执行 fenced `published_at` UPDATE。两步任一
   失败都回滚；这满足“持久副作用后才 ACK”，同时消除 delivery 已提交但 outbox ACK 丢失的双事务
   窗口。重复 outbox 投递只命中唯一 delivery，不产生第二个客户端事件事实。
3. **owner 留在既有 application。** `slg_scheduler` 继续拥有 outbox owner，并新增受监督、有界的
   delivery scan/claim owner；它只通过 `slg_store_api` 改权威状态。`slg_gateway` 只拥有当前认证
   connection 和节点内 admission credit，断线不改变 delivery。Gateway 不直接查询或更新 MySQL。
4. **临时传输走 `slg_core` 稳定总线。** 新增传输中立、同步 admission 的 core delivery bus；
   scheduler 在一个共享 monotonic deadline 内探测 gateway admission handler。`pg` 只发现候选，
   accepted 只表示当前连接有 credit 并已接收稳定 delivery，不是持久 ACK。禁止 scheduler 调用
   gateway 内部模块、依赖 `global` 名称或直接向 connection 执行无界 `Pid !`。
5. **客户端 ACK 回到 scheduler facade。** Gateway 通过与现有 account/player/world client 相同的
   `erpc` 适配方式调用远端 `slg_scheduler_api`，所有 scheduler 候选共享一个总 deadline并复用原
   delivery IDs；这不把 scheduler 加入 Gateway 的 `.app.src` 静态 applications。scheduler facade
   只接受已认证 `player_id` 与最多 32 个稳定 delivery ID，store 按 player fence 幂等写 ACK。
6. **不新增 OTP application，不重划既有职责。** MySQL 权威仍属 `slg_store`，持久扫描/恢复仍属
   `slg_scheduler`，连接/编码仍属 `slg_gateway`。因此 A0 决定记录在本阶段账本即可，不另建 ADR。
   若实现改为 Gateway 直连 store、增加 `scheduler -> gateway` 静态依赖、创建新 application 或让
   Redis/ETS/`pg` 承担 delivery 权威，必须暂停并新增 ADR。

### 公开 facade 与协议冻结

- `slg_store_api` 后续只暴露稳定 map/ID：原子 project+outbox ACK、claim deliveries、retry/release
  delivery、按认证 player 批量 ACK 和查询 health/backlog；不暴露 tx 以外的连接 PID 或 SQL。
- `slg_scheduler_api` 后续公开 client ACK 与 delivery health；outbox/delivery worker 仍是内部实现。
  `slg_gateway_api` 只公开 delivery admission/health 所需的稳定入口，session PID、callback message
  和 `global` 名称保持内部。
- Protobuf 不修改 Envelope 1～7。兼容追加 `WsDelivery`（delivery/event ID、wire event type、原
  correlation、payload/version、occurred time）、`AckWsDeliveriesRequest` 和 response；ACK 列表
  上限 32，重试复用原 command/delivery ID。领域 event payload 继续使用已发布字段；没有 wire
  contract 的内部 outbox event 不生成 WS delivery。
- 第一条实现链只投递明确 actor-owned 的 `MarchChanged`、`TileChanged` 与 `TaskChanged`；世界
  广播、附近玩家 fan-out、`BuildingChanged`/`ResourceChanged` 在相应 wire contract 与接收者规则
  冻结前不实现。领域事务必须显式写 `recipient_player_id`，完成 task 需从权威行读取 player，不能
  让 relay 反查并猜测。

### 后续切片与准确文件范围

下一切片 A1 只建立 schema/store 原语，不启动 scheduler 或 WS 实现，手写范围冻结为：

- `apps/slg_store/priv/migrations/027_add_outbox_ws_recipient.sql`
- `apps/slg_store/priv/migrations/028_create_websocket_deliveries.sql`
- `apps/slg_store/src/slg_store_migrator.erl`
- `apps/slg_store/src/slg_store_outbox.erl`
- `apps/slg_store/src/slg_store_api.erl`
- 新增 `apps/slg_store/src/slg_store_ws_delivery.erl`
- `apps/slg_store/test/slg_store_tests.erl`
- 新增 `apps/slg_store/test/slg_store_ws_delivery_real_SUITE.erl`

A1 必测：v26 克隆只应用 027/028、两 migration 中断补账与漂移拒绝、project+fenced outbox ACK
原子性、重复 event 唯一 delivery、旧 outbox/delivery claim 拒绝、离线/背压 retry 不进入永久
failed、按错误 player ACK 拒绝及重复 ACK 幂等。A1 不修改领域 repository、scheduler、gateway、
protocol 或生成文件；这些在 store 契约稳定后分为 A2（recipient 写入与 scheduler/core relay）和
A3（Protobuf、gateway admission、真实二进制 WS/断线 CT），避免跨四个 application 同时写入。

### A1 实现与隔离验证计划

A1 已按上述 store-only 范围实现：outbox 可空 recipient、MySQL delivery 表、从锁定 outbox 行
读取事件的原子 project+ACK、delivery claim/release/fail、按认证 player 批量 ACK 及 backlog
health。临时离线与背压 release 只增加可观测 attempts 并有界退避，不因次数达到固定上限进入
failed；只有上层明确判定永久坏 payload 时才调用 fail。客户端 ACK 不要求旧发送 claim 仍有效，
但一次最多 32 个 ID，且任一 ID 不存在、属于其他 player 或已 failed 时整批回滚。

真实 CT 只允许按以下步骤准备环境：

1. 从 checksum 可信、版本精确连续为 1～26 的只读 `slg_migration_base_v26` 克隆一个唯一专用
   schema；只复制结构和 `schema_migrations`，不使用或修改默认 `slg` 开发库。
2. 只向测试用户授予该 clone 权限，并令 `SLG_STAGE13_SCHEMA` 与 `SLG_MYSQL_DATABASE` 完全相同；
   suite 明确拒绝默认 `slg`、空值、不一致名称、空库、缺版本或混入 27+ 的输入。
3. suite 在任何本阶段 DDL 前检查版本精确为 1～26 且 `schema_status=pending`，随后要求
   `migrate/0` 实际返回且只返回 `[27,28]`。所有 case 复用同一 schema，显式 SQL 推进 claim
   到期，不使用固定 sleep。
4. 聚焦 case 覆盖 027/028 DDL 已提交但账本未记录的补记、缺索引漂移拒绝、投影/最终 outbox
   fence 原子性、重复投影、delivery 接管、错误 player/重复 ACK 和离线 release。suite 只启动
   `slg_store`；结束后由协调者统一删除 clone，不触及 v26 基线或 Compose 开发库。

当前工作区没有已准备且获授权的 v26 clone，因此真实 MySQL 路径保持“未验证”；仅编译 suite
并确认其在缺少显式环境时 skip，不能把该结果写成 CT 通过。

| A1 开发态命令 | 结果 |
|---|---|
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 compile` | 通过；首次暴露的新模块 unused warning 已修正，最终输入再次编译通过 |
| `rebar3 eunit --module=slg_store_tests` | 通过，25 tests，0 failures |
| `rebar3 ct --suite apps/slg_store/test/slg_store_ws_delivery_real_SUITE.erl`（未设置真实环境） | suite 编译成功；4 cases 全部明确 skip，0 passed，不构成真实 CT 证据 |

## A2：recipient 与 scheduler/core relay 设计冻结

本节冻结并记录 A2 的输入与文件边界。A2 已完成 store/core/scheduler 侧最小实现；仍没有
Gateway、Protobuf 或真实 WebSocket 证据，不能据此声明 Stage 13 通过。

### enqueue 来源审计与允许列表

当前生产代码只有以下 outbox 来源；`aggregate_id` 的含义随来源变化，不能作为 recipient：

| 来源 | 现有事件 | A2 WS 决定 | recipient 权威来源 |
|---|---|---|---|
| `slg_account_repository` | `account.registered`、`account.session.created`、`account.session.revoked` | 禁止；均保持 NULL | 只有 account owner，尚无可证明的在线 player |
| `slg_player_repository` | `city.building.upgrade_started`、`player.created` | 禁止；均保持 NULL | 本阶段没有已冻结的 `BuildingChanged`/player-created wire contract |
| `slg_world_build_repository` | `tile.changed.v1`、`task.changed.v1`（要塞开始/完成） | 允许，且只作为发给建造 actor 的私有回显，不在 A2 做附近玩家广播 | 开始事务使用已锁定且 `status=1` 的 `cities JOIN players` 返回的 `p.id`；完成事务使用已锁定 `world_buildings.player_id` |
| `slg_world_march_repository` | `march.started.v1`、`march.arrived.v1`、`march.completed.v1`、配套 `task.changed.v1` | 允许，全部只发给该 march 的 actor | 开始事务使用 `FOR UPDATE` 锁定并验证所有权的 `troops.player_id`；arrival/source-confirm 使用已锁定 `marches.player_id` |

A2 的唯一允许列表因此为 `march.started.v1`、`march.arrived.v1`、`march.completed.v1`、
`tile.changed.v1`、`task.changed.v1`。repository 必须把上述权威查询实际返回的 player ID 同时写入
事件 payload 所需 actor 字段与 `recipient_player_id`；不能仅复用 facade 输入，也不能让 relay 根据
`aggregate_type`、`aggregate_id`、task payload 或 event payload 反查/猜测。事务最终 epoch/task
fence 失败时，recipient 与 outbox 行必须随领域写入一起回滚。历史 NULL 行继续走原 generic outbox
兼容路径，不补猜 recipient；携带 recipient 但事件类型不在允许列表的行 fail closed，经 fenced
retry 最终隔离并告警，不生成 delivery。

### relay owner、总 deadline 与有界队列

- outbox owner 仍是现有 `slg_scheduler_outbox_worker`，同一时刻最多一个 temporary I/O child；claim
  batch 保持默认 32、硬上限 1000。新增 `outbox_cycle_timeout_ms` 默认 5000，并像 task worker 一样
  由 owner watchdog 终止超时 child；job 从单一 monotonic deadline 扣减所有 project、legacy
  dispatch 与 retry 预算，禁止每事件重置 5 秒。deadline 用尽后不再做不可控 admission；尚未处理的
  claim 留待 30 秒 lease 到期接管，不能越过共享预算伪造完成。
- 带允许 recipient 的 outbox 不再投给无类型 event mailbox；job 直接调用 A1 的
  `project_ws_delivery(EventId, OwnerId)`，由 store 在同一事务完成 delivery 幂等插入与 outbox
  fenced ACK。NULL recipient 保留既有 generic `publish_event`/显式 durable ACK 兼容语义，本切片
  不删除公开 API。claim 丢失只计 fenced takeover；临时 store/handler 错误调用
  `retry_outbox/3` 有界退避，永久坏 targeted event 也经现有 max-attempts 进入 outbox `failed_at`，
  不阻塞同批其他事件。
- 新增独立 `slg_scheduler_ws_delivery_worker` 作为 delivery claim owner，同样最多一个 active child、
  batch 默认 32、共享 cycle deadline 默认 5000、claim lease 默认 30 秒。它不是第二份队列：MySQL
  `websocket_deliveries` 是唯一 backlog。无 handler、无连接、busy、timeout、节点中断等临时失败
  必须以当前 owner fenced release 并有界退避；admission accepted 后保持 claim，等待 client ACK，
  ACK 前崩溃或断线由 lease 到期重放。只有 A3 编码层能证明 payload 永久无效后才允许调用
  `fail_ws_delivery/3`。
- 新的 `slg_core_delivery_bus` 只做 `pg` 候选发现和同步有界 admission：候选总上限 320，每个
  delivery 最多探测旋转窗口 32 个 handler，所有候选共享调用方剩余 deadline。只接受稳定 map/ID，
  用 `gen_server:call` 获得 `accepted | {retry, Reason} | {error, Reason}`；禁止直接 `Pid ! Event`、
  暴露注册名或把 PID 写入持久状态。`accepted` 仅表示 Gateway handler 后续有 credit，不触发 MySQL
  ACK。core 仍只依赖 `kernel/stdlib`，scheduler 仍只依赖 `slg_core/slg_store`；不新增应用依赖或环。
- scheduler I/O supervisor 仍不排队：task、outbox、delivery 三个串行 owner 各最多一个 child，稳态
  active child 上界为 3；重复 `run_once` 在对应 owner busy 时立即返回 busy。health/metrics 必须暴露
  cycle deadline、busy、projected/retried/fenced、delivery claimed/accepted/released、backlog 与最老
  未 ACK 年龄，不能只暴露进程存活。

### A2 准确文件范围

A2 生产代码只允许修改/新增以下文件：

- `apps/slg_world/src/slg_world_build_repository.erl`
- `apps/slg_world/src/slg_world_march_repository.erl`
- 新增 `apps/slg_core/src/slg_core_delivery_bus.erl`
- `apps/slg_scheduler/src/slg_scheduler.app.src`
- `apps/slg_scheduler/src/slg_scheduler_api.erl`
- `apps/slg_scheduler/src/slg_scheduler_bus.erl`
- `apps/slg_scheduler/src/slg_scheduler_config.erl`
- `apps/slg_scheduler/src/slg_scheduler_io_worker.erl`
- `apps/slg_scheduler/src/slg_scheduler_metrics.erl`
- `apps/slg_scheduler/src/slg_scheduler_outbox_job.erl`
- `apps/slg_scheduler/src/slg_scheduler_outbox_worker.erl`
- `apps/slg_scheduler/src/slg_scheduler_sup.erl`
- 新增 `apps/slg_scheduler/src/slg_scheduler_ws_delivery_job.erl`
- 新增 `apps/slg_scheduler/src/slg_scheduler_ws_delivery_worker.erl`

A2 聚焦测试只允许修改：

- `apps/slg_core/test/slg_core_tests.erl`
- `apps/slg_core/test/slg_applications_SUITE.erl`
- `apps/slg_scheduler/test/slg_scheduler_tests.erl`
- `apps/slg_scheduler/test/slg_scheduler_real_SUITE.erl`
- `apps/slg_world/test/slg_world_build_real_SUITE.erl`
- `apps/slg_world/test/slg_world_march_real_SUITE.erl`

不修改 `slg_core_task_bus`，它只作为共享 deadline/候选窗口的已验证模式；不修改 account/player
repository、Gateway、Protobuf、生成文件、A1 schema/store 原语或任何 `.app.src` 依赖方向。若实现
需要超出上述范围、让 scheduler 静态依赖 Gateway、或需要新的 wire event，必须暂停并重新冻结。

### A2 测试矩阵

| 层次 | 必须覆盖的断言 |
|---|---|
| repository 真实 MySQL CT | fort 开始/完成的 tile+task 与 march 开始/arrival/source-confirm 的 march+task 均写入锁定 actor recipient；错误 player、旧 epoch、过期 task claim 的事务不遗留 targeted outbox；重复 command/task 不新增 event；account/player/城建既有事件仍为 NULL |
| core EUnit | 0/1/多 handler、跨节点 PID、确定性排序与 attempts 旋转；最多探测 32、总成员超过 320 fail closed；busy/timeout/进程退出分类正确，所有候选共享一个 deadline 而非逐候选重置 |
| scheduler EUnit | targeted allowlist 走原子 project 且不走 generic bus；NULL 事件保持兼容；unsupported recipient、project 暂错、旧 owner 分别 retry/failed、fenced；outbox 与 delivery 处理到 deadline 即停；accepted 不 ACK，no-connection/busy/timeout fenced release；重复 run_once 返回 busy且 child 上界不增长 |
| scheduler + A1 真实 MySQL CT | claim targeted outbox 后只产生一个 delivery 并原子 published；project 后 worker 中断可重放且不重复；delivery admission 后 client ACK 前中断、claim 到期换 owner、旧 owner release 失败；重复 ACK 幂等；无 handler不变成永久失败；health backlog/oldest age 与权威行一致 |
| 应用监督 CT | 新 delivery worker 位于 scheduler supervision tree；temporary child 超时被 watchdog 清理，迟到 Ref 不覆盖新 cycle；停止/重启 scheduler 后仅依靠 MySQL 恢复，不依赖 `pg` 或 mailbox |

真实 MySQL case 继续要求独立、获授权且从精确 v26 基线应用 027/028 的 Stage 13 schema；A2 不因
本机 Compose 可用而触碰默认开发库。双 peer Gateway、二进制 Protobuf、连接顶号与断线补推属于
A3，本矩阵不得用 fake handler 的 accepted 冒充这些证据。

### A2 实现与开发态证据

- 14 个生产文件严格按上述范围实现：fort/march 的允许事件从同一事务锁定的权威 owner 行写入
  recipient；core 新增 32 候选窗口、320 handler 上限和共享 deadline 的同步 delivery bus；
  scheduler 分离 outbox project 与 delivery admission owner，两个 worker 均保持单 active child、
  busy 拒绝、5 秒 watchdog 与 30 秒 lease。NULL recipient 的 generic handler/显式 ACK 语义保留。
- 6 个测试文件严格按上述范围更新：repository 真实 suite 断言 actor recipient；core EUnit 覆盖
  总 deadline、attempt 轮转与容量 fail closed；scheduler EUnit 覆盖允许列表、legacy 分流、投影
  暂错/旧 owner、admission/release、deadline、busy/watchdog；scheduler 真实 suite 新增 targeted
  project、admission 不 ACK 与 player-fenced client ACK，但只在显式专用 Stage 13 schema 下执行。
- 本轮没有获授权且由精确 v26 基线应用 027/028 的专用 schema，因此未运行真实 MySQL CT；测试
  源已随聚焦 EUnit 编译，但这不是 CT 通过证据。Gateway、二进制 Protobuf、顶号和断线仍留给 A3。

| A2 开发态命令 | 结果 |
|---|---|
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 compile` | 通过，无编译错误 |
| `rebar3 eunit --module=slg_core_tests` | 通过，18 tests，0 failures |
| `rebar3 eunit --module=slg_scheduler_tests` | 通过，11 tests，0 failures |
| `rebar3 eunit --application=slg_world` | 命令通过；该 application 当前发现 0 个 EUnit，repository 行为仅由未运行的真实 CT 覆盖 |

## A3：二进制 WS delivery、连接 credit 与客户端 ACK 设计冻结

本节先冻结 A3 的协议、Gateway owner 和证据边界，现已落地生产代码、生成 Protobuf、聚焦测试与
首个真实 ACK case；断线重放、顶号/credit 和坏 payload 隔离的真实 socket case 仍未实现，继续作为
候选发布阻塞，不能据此声明 A3 或 Stage 13 完成。
现有 `Envelope` 的字段号 `1..7` 已发布，A3 不新增、删除或改变这些字段；Gateway 也不增加对
`slg_scheduler`/`slg_store` 的静态 application 依赖。

### 兼容协议追加与 payload 映射

在 `slg_protocol_v1.proto` 只追加以下独立 message，并由既有生成脚本重建 pb 文件，禁止手工编辑
generated module：

| message / wire type | 冻结字段号 |
|---|---|
| `WsDelivery` / `ws.delivery.v1` | `delivery_id=1`、`event_id=2`、`event_type=3`、`correlation_id=4`、`payload=5`、`payload_version=6`、`occurred_at=7` |
| `AckWsDeliveriesRequest` / `ws.delivery.ack.request.v1` | `delivery_ids=1`（repeated uint64） |
| `AckWsDeliveriesResponse` / `ws.delivery.ack.response.v1` | `acked=1`、`already_acked=2` |

ACK 请求必须来自已认证连接，`player_id` 只取认证 session，不信任 Envelope `actor_id`；请求包含
`1..32` 个非零 delivery ID 和合法的稳定 `command_id`。重复 ACK 允许 `acked` 转为
`already_acked`，但终态和领域副作用不变。A3 不引入 `oneof`，单帧连同 Envelope 与嵌套 payload
仍必须不超过 64 KiB。

新增 Gateway 内部纯 codec 只白名单映射已经允许的持久事件，不透传任意 JSON map：

- `march.started.v1`、`march.arrived.v1`、`march.completed.v1` 编为既有 `MarchChanged`，外层
  `event_type=march.changed.v1`；started 使用 `arrival_task_id`，arrived 使用
  `source_confirm_task_id`，completed 的 `task_id` 为空，缺失坐标保持 Protobuf 默认值并由 state
  区分语义。
- `tile.changed.v1` 与 `task.changed.v1` 分别编为既有 `TileChanged`、`TaskChanged`。
- unsupported type、坏 JSON、字段类型错误或封装后超 64 KiB 是明确 permanent encoding error；
  只有这种结果才允许 scheduler 通过 A1 已有 `fail_ws_delivery/3` fenced 终结该 delivery，且不得
  阻塞同 player 后续合法 delivery。无连接、busy、timeout 和进程退出仍是 temporary release/retry。

### Gateway admission owner、credit 与顶号/断线语义

新增单个受监督的 `slg_gateway_delivery_admission` `gen_server` 作为每个 Gateway 节点的 connection
registry 与 admission credit owner，并通过 `slg_gateway_api` 暴露稳定 facade。它加入现有
`slg_core_delivery_bus` 只接收稳定 map/ID；WS handler PID、callback 消息形状和内部注册名不公开。

- 新认证连接注册时生成稳定 binary incarnation（不使用 reference，也不持久化），在同一个 owner
  中替换当前 PID/incarnation 并执行现有 `global:re_register_name`。`global` 仅是跨节点当前连接提示，
  不是 delivery/ACK 权威。
- admission 只接受 `global` 当前 PID 同时等于本节点 registry 当前 PID 的连接；无连接或当前连接
  在其他节点返回 retry。编码必须先于 credit 预留。
- 配置冻结为每 batch 32、每连接最多 32 个未 ACK delivery、每节点最多 64 个 outstanding、连接
  mailbox 阈值 64。达到任一上限即 busy，不向 mailbox 继续写入；同一 pending delivery ID 的重复
  admission 幂等返回 accepted，不能二次发送或重复占 credit。
- owner monitor 当前连接；down、断线和顶号只清理匹配 PID+incarnation 的节点内 registry/credit，
  不写 MySQL ACK/failed。旧连接 terminate 也必须携带并核对 incarnation，不能删除新连接。
- handler 只处理匹配当前 incarnation 的 `{slg_ws_delivery,...}`。旧连接一旦收到
  `SessionReplaced` 就进入 replaced 状态并忽略后续 delivery；线性化点之前已经写入 socket 的事件
  允许出现，线性化点之后的新事件只能进入新连接。
- socket write、Cowboy callback 返回、mailbox send 及 admission accepted 都不是持久 ACK。ACK 前
  断线后 MySQL row 保持 pending，claim 到期由 scheduler 重放；重连完成认证/顶号后依赖现有有界
  poll 补推，不把内存 cursor 当权威，也不在 A3 增加额外 wake-up 协议。

### ACK 远程路由与共享总 deadline

新增 `slg_gateway_scheduler_client`，通过 `slg_core_api:service_nodes(scheduler)` 发现候选；为此
`slg_scheduler_app` 在 supervisor 成功启动后登记 transient `scheduler` 服务成员。Gateway 只在
`erpc` 中引用公开 `slg_scheduler_api:ack_ws_deliveries/2`，不修改 `.app.src` 依赖方向，也不直接访问
store。

一次 ACK 请求的所有候选共享一个 monotonic 总 deadline（默认 1000 ms）：按稳定 player/ID key
确定候选起点，每次 `erpc:call` 前重算剩余时间，禁止给每个节点重新分配完整 timeout。只有 scheduler
返回 player-fenced 成功后，admission owner 才释放请求中 ID 的本地 credit 并回 ACK response；
timeout、无 scheduler、错误 player 或 store 暂错均不清 credit、不伪造成功，客户端以相同
command/delivery ID 重试。A2 job 仅需增加 permanent encoding 分支，其他 accepted/release 语义不变。

### A3 准确文件范围

A3 生产代码只允许修改/新增以下 13 个文件：

1. `apps/slg_protocol/priv/proto/slg_protocol_v1.proto`
2. `apps/slg_protocol/src/slg_protocol_v1_pb.erl`（只由生成脚本生成）
3. `apps/slg_protocol/src/slg_protocol_api.erl`
4. `apps/slg_gateway/src/slg_gateway.app.src`
5. `apps/slg_gateway/src/slg_gateway_api.erl`
6. `apps/slg_gateway/src/slg_gateway_config.erl`
7. `apps/slg_gateway/src/slg_gateway_sup.erl`
8. `apps/slg_gateway/src/slg_gateway_ws_handler.erl`
9. `apps/slg_gateway/src/slg_gateway_delivery_admission.erl`（新增）
10. `apps/slg_gateway/src/slg_gateway_delivery_codec.erl`（新增）
11. `apps/slg_gateway/src/slg_gateway_scheduler_client.erl`（新增）
12. `apps/slg_scheduler/src/slg_scheduler_app.erl`
13. `apps/slg_scheduler/src/slg_scheduler_ws_delivery_job.erl`

A3 聚焦测试只允许修改/新增以下 5 个文件：

1. `apps/slg_protocol/test/slg_protocol_tests.erl`
2. `apps/slg_gateway/test/slg_gateway_tests.erl`
3. `apps/slg_scheduler/test/slg_scheduler_tests.erl`
4. `apps/slg_core/test/slg_applications_SUITE.erl`
5. `apps/slg_gateway/test/slg_gateway_ws_delivery_real_SUITE.erl`（新增）

不修改 `slg_scheduler_api`（A2 已有公开 ACK）、`slg_core_delivery_bus`、store、领域 repository 或
既有 account real suite。若实现发现必须越过上述清单，应停止 A3 并重新冻结范围，而不是顺手扩展。

### A3 测试矩阵与真实 WS CT 策略

| 层次 | 必须证明的行为 |
|---|---|
| protocol EUnit | 三个追加 message 往返、Envelope `1..7` 兼容、嵌套事件类型/字段映射、ACK 1/32/33 与零 ID、封装后 64 KiB 边界 |
| gateway EUnit | 无/远端连接、mailbox busy、每连接 32/节点 64、重复 delivery、DOWN 清理、stale incarnation、顶号线性化；scheduler client 多候选共享 1000 ms deadline且不逐候选重置 |
| scheduler/core 聚焦测试 | Gateway admission permanent 才 fenced fail，temporary 仍 release；scheduler 服务成员随 application 生命周期登记/清理，既有 distributed admission 语义不回退 |
| 真实二进制 WS CT | 真实 Cowboy TCP/WebSocket、二进制 Protobuf 与 MySQL delivery 行共同证明客户端可见、ACK、重放、背压和顶号；不能用 callback 直调或 fake handler 的 accepted 替代 |

真实 suite 继续使用显式 `SLG_REAL_DB_TESTS=true`，且 `SLG_STAGE13_SCHEMA` 必须精确等于非默认
`SLG_MYSQL_DATABASE`；schema 必须是获授权的独立 v26 clone 并验证只应用 027/028，绝不触碰当前
Compose 开发库。suite 使用唯一 namespace/稳定 ID、显式 SQL 推进 claim 到期和有界 eventually，
禁止长时间固定 sleep。至少覆盖：

1. targeted outbox 到 project、真实 WS `ws.delivery.v1`；ACK 前 DB 未确认，真实 ACK request 后确认。
2. 发送后 ACK 前断线，显式推进 claim 后重连收到同一 delivery/event，且 DB 无重复 row。
3. 离线 release 后连接补推；旧 socket 收到 `SessionReplaced` 并关闭，新 delivery 只到新 socket。
4. 33 个 delivery 只接纳 32；ACK 释放 credit 后第 33 个可投递，节点 outstanding 不超过 64。
5. 错 player ACK 整批拒绝且 row 不变，重复 ACK 幂等；坏 payload 永久失败但后续合法 row 可达。
6. 断开/暂停 Redis 后 MySQL delivery 仍可恢复；连接 mailbox/超大帧触发有界 busy/permanent 分类而
   不关闭健康连接或伪造 ACK。

以上真实 CT 只有在专用 clone 与所需 peer/Redis 条件具备时才可成为候选发布证据；环境不具备时应
明确 skip/阻塞，不能将本设计冻结记为门禁通过。

### A3 实现与开发态证据

- 兼容追加的三个 Protobuf message、Gateway 白名单 codec、受监督 admission/credit owner、当前
  connection incarnation fencing、scheduler ACK 服务发现及共享 1000 ms deadline 已按冻结范围落地；
  顶号后的旧连接也会拒绝关闭完成前已排队的客户端命令/ACK，不只忽略迟到 delivery。
- protocol/gateway/scheduler/core 聚焦 EUnit 覆盖追加 message、Envelope 兼容、五类事件映射、0/33
  ACK 拒绝、64 KiB permanent 分类、重复 admission、credit、stale incarnation 和共享 deadline。
- `slg_gateway_ws_delivery_real_SUITE:delivery_ack_over_binary_websocket` 已实现真实 Cowboy TCP upgrade、
  masked 二进制 Protobuf 认证、targeted outbox project、真实 scheduler delivery admission，以及 ACK
  前 `acked_at IS NULL`、客户端 ACK response 后 `acked_at IS NOT NULL`。suite 只读要求精确 v28，
  不执行 migration；当前宿主没有容器网络端口，因此仅完成 test-profile 编译并由 guard skip，尚无
  真实通过证据。
- 同 suite 其余三个 case 仍明确 skip：断线重放、顶号/32 credit 及坏 payload 隔离没有真实 socket
  证据，仍是候选发布阻塞。协调者已创建独立 Compose project `slg-stage13-candidate`，其 schema
  `slg_stage13_candidate` 当前是精确 v26 clone；后续先由 store suite 只应用 027/028，再在同一容器
  网络运行本 suite，禁止使用默认开发库。

## B：真实 world handler 双 peer 故障 CT 设计冻结

本节先冻结用于关闭 Stage 11 P2/P3 与 Stage 12 P2 的最小证据范围，现已实现 production test seam
与真实双 peer suite；真实 v28/MySQL 故障路径仍未执行。历史 suite 的能力边界如下：

- `slg_world_lease_real_SUITE:dual_peer_single_owner` 已用两个完整 world peer 证明单 owner、显式
  lease 到期和更高 epoch 接管，但没有投递 fort/march task。
- `slg_world_build_real_SUITE:scheduler_to_owner_completion` 使用真实 build handler，但 handler 与
  scheduler 位于同一节点；`completion_fences_expired_claim` 依赖固定 1200 ms 推断 worker 已到最终
  DML，不能关闭 Stage 11 P3。
- `slg_world_march_real_SUITE:claim_expiry_source_takeover_recovery` 通过直接 repository 调用和 SQL
  到期模拟中断，未在 admission `accepted` 后终止真实 `slg_world_command_io_worker`。
- `slg_applications_SUITE:distributed_typed_task_delivery` 的远端订阅者是可编程 test handler，只能
  证明 typed bus/远端 PID 契约，不能替代真实 world handler、MySQL transaction 与 lease 接管。

### 确定性最终 DML 屏障

B 只为 test profile 增加 `slg_world_config:final_dml_barrier/3` 内部 seam；production profile 中该
函数必须编译为 no-op，不能新增 release 配置、公开 facade、持久字段或运行时依赖。三个 repository
完成事务在**最后一条 fenced multi-table DML 紧邻处**调用同一 seam：

| point | before 屏障位置 | after 屏障位置 |
|---|---|---|
| `fort_complete` | 已锁定 building/task、已准备 completion outbox，尚未执行最终 `UPDATE ... JOIN partition_leases/tasks` | 最终 DML 已返回成功但 transaction callback 尚未返回/commit |
| `march_arrive` | 已锁定 march/arrival task、已写 confirm task 与 arrival outbox，尚未执行最终 target fence | 最终 target DML 已返回成功但 transaction 尚未 commit |
| `march_confirm` | 已锁定 march/confirm task、已写 completed outbox，尚未执行最终 source fence | 最终 source DML 已返回成功但 transaction 尚未 commit |

test callback 使用稳定 binary `barrier_id`、point/phase 和稳定 task/march/building/owner/epoch 元数据
向 CT controller 报到，并在 worker 自身 mailbox 等待同一 barrier ID 的 release。worker PID 只作为
本次受控 peer 故障注入目标，既不持久化也不进入 production API。屏障必须发生在真实
`slg_world_command_io_worker` 的 MySQL transaction 内；禁止用 handler mailbox、固定
`timer:sleep/1` 或“进程仍存活”推断已经到达 DML。

`before` 用于确定性地在最后 mutation 前终止 worker或显式改变 lease；`after` 用于在最终 DML
已执行但 commit 尚未发生时终止整个 owner node，证明连接关闭回滚未提交 mutation/outbox。每个
屏障等待和 controller 等待都有独立硬超时；超时必须失败并输出 barrier ID/point/phase，而不是
自动 release 后继续通过。

### 双 peer 拓扑、claim/lease 推进与中断点

新增 `slg_world_failure_real_SUITE`，根 CT 节点启动 `slg_core/slg_store` 并以稳定 scheduler owner
显式 `claim_task`；随后通过 `slg_core_task_bus:dispatch/2` 获得真实 handler 的同步 admission
`accepted`。两个 peer 均启动完整 `slg_store + slg_world` supervision tree，使用同一专用 MySQL
schema、不同 world owner incarnation，并等待目标 Partition 在 MySQL 与节点内投影中恰好一个
`write_owner`。不得直接调用 handler callback 或用 test handler 替代。

冻结两个 case：

1. `fort_owner_node_crash_after_final_dml`：投递真实 fort completion，在 `fort_complete/after` 屏障
   到达后停止当前 Partition owner peer。先断言 transaction 回滚，building 仍 constructing、task
   仍由旧 scheduler claim running、completion outbox 不存在；再用 SQL 显式把 task claim 与
   Partition lease 设为数据库当前时间之前，令存活 peer 取得更高 epoch。`recover_tasks` 后以原
   task ID/新 scheduler owner 重领；在新完成前分别重放旧 scheduler claim 与旧 owner/epoch，均须
   fenced 拒绝且权威行不变，最后经存活 peer 的真实 handler 完成。
2. `march_worker_and_owner_node_failures`：arrival admission 后在 `march_arrive/before` 精确终止
   受监督 worker（node 保持在线），显式到期旧 claim、`recover_tasks` 并以同一 arrival task ID
   重领，证明旧 scheduler claim 不可提交而真实 handler 只产生一次 target 效果。随后领取
   source-confirm task，在 `march_confirm/after` 到达后停止 source owner peer；显式到期 confirm
   claim 与 source lease，由存活 peer 以更高 epoch 接管。新完成前重放旧 claim/旧 epoch必须被
   拒绝，最后由真实 march handler 收敛到 completed。

所有 SQL 到期都使用 `DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND)`（或等价单条 update）并
立即查询确认；不等待真实 30 秒 lease/claim。owner node 停止后禁止自动重启同名 peer掩盖接管；
worker kill 后则必须断言 handler/supervisor 仍存活且 in-flight 最终释放。`eventually` 只用于 pg
传播、peer bootstrap、owner 投影与终态观察，必须有短轮询间隔和总上限，不能替代故障屏障。

### 权威断言与旧 owner 重放

fort case 最终必须同时断言：恰好一个 building、资源只在 start 事务扣减一次、task succeeded、
start/completion 的 tile/task outbox 各一个；crash 窗口不遗留部分 completion event。march case
最终必须同时断言：恰好一个 march、troop 只位于 target 且 `idle/active_march_id=NULL`、arrival 与
confirm task 均 succeeded、confirm task 只创建一次、五个既有 march/task outbox event 均唯一。

每次旧 scheduler owner、旧 Partition owner/epoch 的重放都要在新 owner commit **之前**执行，
断言返回 `not_owner`/claim fenced，并立即读取 MySQL 证明状态、task、outbox 未改变；不能用终态
的 `already_completed` 代替旧 epoch 被拒证据。Redis/`pg`/节点内 ownership 只用于发现和等待，
最终断言全部读取 MySQL。

### B 专用环境与节点契约

- suite 仅在 `SLG_REAL_DB_TESTS=true`、`SLG_STAGE13_SCHEMA` 与 `SLG_MYSQL_DATABASE` 完全相同且
  schema 名不是默认开发/test 名时运行。输入必须是获授权的只读 v26 基线 clone 已应用 027/028
  后的独立 v28 schema；DDL 前验证 `schema_migrations` 精确连续 `1..28`、最大版本 28 且
  `slg_store_api:health()` 的 `schema_status=ready`。B 不执行 migration、不复用 A3 WS suite 正在使用的
  schema，也不触碰当前 Compose 开发库。
- 根 CT 必须以具名节点运行；若 `node()=nonode@nohost` 或 cookie 为 `nocookie` 则明确 skip。
  推荐入口为 `rebar3 ct --suite apps/slg_world/test/slg_world_failure_real_SUITE.erl --sname
  slg_stage13_world_failure --setcookie <stage13-test-cookie>`。两个 `peer:start_link` 都显式传入从根节点
  读取的同一 cookie、`connection => standard_io` 和当前 code paths；启动后逐个 `net_adm:ping` 并
  验证 pg 中真实 build/march handler 的远端 PID。
- MySQL schema、Redis task key/partition-route namespace、fixture ID 与 barrier ID 均按本次 suite
  唯一派生；finally 只删除本 suite 创建的领域行/Redis key并停止所持 peer。schema 的创建/删除
  仍由外部获授权协调者负责，suite 不执行 `DROP DATABASE`。

### B 准确文件范围

B 后续实现只允许修改以下 3 个 world production 文件：

1. `apps/slg_world/src/slg_world_config.erl`
2. `apps/slg_world/src/slg_world_build_repository.erl`
3. `apps/slg_world/src/slg_world_march_repository.erl`

只允许新增以下 1 个测试文件：

1. `apps/slg_world/test/slg_world_failure_real_SUITE.erl`

不修改现有 task handler、command worker/supervisor、scheduler/core/store、migration、Gateway、
协议或既有 Stage 10/11/12 suite。若 test-profile no-op seam 不能在这四个文件内完成，或真实 peer
暴露必须修复的 production 缺陷，应暂停并重新冻结范围；本设计本身不关闭任何 P2/P3。

### B 实施证据

- 已在唯一新增文件 `apps/slg_world/test/slg_world_failure_real_SUITE.erl` 落地冻结的两个 case。
  suite 根节点只启动 `slg_core/slg_store`，两个 peer 启动完整 `slg_store + slg_world` supervision
  tree；任务由根节点以稳定 scheduler owner 调用 `claim_task`，再经
  `slg_core_task_bus:dispatch/2` 获取真实远端 build/march handler 的同步 `accepted`，没有直接调用
  handler callback 或使用 fake handler。
- 三个获准 production 文件中的 test-profile seam 已分别位于 fort completion、march arrival 与
  march confirm 的最终 fenced multi-table DML 前后；production profile 编译为不可配置的 no-op。
  CT callback 以稳定 barrier ID、point/phase 和稳定业务元数据报到，worker PID 仅用于当次可逆故障
  注入，每次 worker/controller 等待均有 10 秒硬超时，不使用固定 `timer:sleep/1`。
- fort case 在最终 DML 返回、commit 前停止 owner peer，先从 MySQL 断言 building/task/outbox 回滚，
  再以单条 SQL 显式到期 claim/lease、确认到期事实、恢复原 task ID 并等待存活 peer 以更高 epoch
  接管；新完成前分别重放旧 scheduler claim 与旧 Partition owner/epoch，立即比较 MySQL 快照，最终
  再走真实 handler，并断言单 building、资源只扣一次、task succeeded 及四条 start/completion
  tile/task outbox event 唯一。
- march case 在 arrival 最终 DML 前精确终止受监督 transaction worker，并断言 handler/supervisor
  存活且 in-flight 释放；显式恢复同一 arrival task 后只产生一次 target 效果和一个 confirm task。
  confirm 最终 DML 返回、commit 前停止 source owner peer，再显式推进 claim/source lease、执行旧
  claim/旧 epoch 重放并由存活 peer 收敛；最终从 MySQL 断言单 march、troop 仅在 target 且 idle、
  两 task succeeded、confirm task 唯一及五条 march/task outbox event 唯一。
- suite 在任何 fixture 写入前严格要求 `SLG_REAL_DB_TESTS=true`、`SLG_STAGE13_SCHEMA` 与非默认
  `SLG_MYSQL_DATABASE` 完全相同、具名根节点和非 `nocookie` cookie；只读验证 migration 版本集合
  精确为 `1..28` 且 `slg_store_api:health()` 的 `schema_status=ready`。suite 不调用 migrate，不创建或
  删除 schema；环境未获授权时安全 skip，不能作为真实故障门禁通过证据。

## 门禁账本

| 命令 | 范围/环境 | 结果 |
|---|---|---|
| `git diff --check` + untracked 文档的 `git diff --no-index --check` | A0 账本文档；未触及用户其他改动 | 通过 |
| `git diff --check` + Stage 13 untracked 文件逐一 `git diff --no-index --check` | A2 设计冻结后的当前 Stage 13 工作区；未运行生产测试 | 通过；仅有 Git 的 LF→CRLF 工作区提示，无 whitespace error |
| `git diff --check` + Stage 13 untracked 文件逐一 `git diff --no-index --check` | A2 实现、聚焦测试与账本；未触及 Gateway/Protobuf | 通过；仅有 Git 的 LF→CRLF 工作区提示，无 whitespace error |
| `git diff --check` + Stage 13 untracked 文件逐一 `git diff --no-index --check` | A3 设计冻结账本；未写 Gateway/Protobuf 生产代码、未生成 pb、未运行测试 | 通过；仅有 Git 的 LF→CRLF 工作区提示，无 whitespace error |
| `git diff --check` + ledger 的 `git diff --no-index --check` | B 双 peer 故障 CT 设计冻结；未修改 world 生产/测试代码、未运行 CT | 通过；仅有 Git 的 LF→CRLF 工作区提示，无 whitespace error |
| `rebar3 compile` | B 最终 DML seam 与 Stage 13 共享工作区 | 通过 |
| `rebar3 ct --suite apps/slg_world/test/slg_world_failure_real_SUITE.erl` | 未提供获授权 v28 clone、具名节点与 cookie 的当前环境 | suite 编译通过；严格 guard 安全 skip 2 cases，真实双 peer/MySQL 故障路径尚未执行，不能记为通过 |
| `git diff --check` + B untracked suite/ledger 的 `git diff --no-index --check` | B 最终实现；保留 Stage 13 共享改动与用户文件 | 通过；仅有 Git 的 LF→CRLF 工作区提示，无 whitespace error |
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 compile` | A3/B 共享工作区最终开发输入 | 通过，无编译错误 |
| `rebar3 eunit --module=slg_protocol_tests` | A3 协议与 Envelope 兼容 | 通过，13 tests，0 failures |
| `rebar3 eunit --module=slg_gateway_tests` | A3 codec、ACK 边界、admission/credit、incarnation 与 ACK deadline | 通过，最终输入 19 tests，0 failures |
| `rebar3 eunit --module=slg_scheduler_tests` | A2/A3 permanent encoding 与 delivery worker 语义 | 通过，12 tests，0 failures |
| `rebar3 eunit --module=slg_core_tests` | delivery bus 共享 deadline/候选容量 | 通过，18 tests，0 failures |
| `rebar3 ct --suite apps/slg_core/test/slg_applications_SUITE.erl --case all_applications_start ...` | A3 supervision 与 scheduler 服务登记 | 通过，1 case |
| `rebar3 ct --suite apps/slg_core/test/slg_applications_SUITE.erl --case distributed_ws_delivery_admission ...` | 具名节点、远端 PID 同步 admission | 通过，1 case |
| `escript tools/generate_protocol.escript` 前后 SHA-256 比较 | `slg_protocol_v1_pb.erl` 生成一致性 | 通过；前后均为 `5FBD1F18E6D50B7BE6EABC5F79B4E42CF493E08CC05D3C93E55CBFECD9F0D425` |
| `rebar3 ct --suite apps/slg_gateway/test/slg_gateway_ws_delivery_real_SUITE.erl` | 宿主未设置容器内授权 v28 环境 | suite 编译通过；4 cases guard skip，0 passed；首个 ACK case 已实现但未真实执行，其余 3 case 尚未实现，A3 仍阻塞 |
| `git diff --check` + A3 untracked suite/ledger `--no-index --check` | A3/B 最终开发态工作区；保留用户无关项 | 通过；仅有 LF→CRLF 提示，无 whitespace error |

## 最终候选结论（2026-08-23）

### 交付状态

- 功能实现已完成：migration 027/028、outbox 到 durable delivery 的原子投影、scheduler delivery
  worker、跨节点同步 admission、Gateway 连接 credit/顶号 fencing、Protobuf delivery/ACK、断线重放，
  以及 fort/march/task 的明确 recipient 均已落地。
- Web 前端与仓库内测试客户端均在领域状态应用成功后 ACK；ACK 失败会断线重放，去重集合有上限，
  旧 socket 的迟到 frame 不会污染新连接状态。
- 一次全量评审结果为 P0=0、P1=5、P2=3、P3=1；原 P1/P2 已修复。唯一增量复审未发现新
  P0/P1，原问题 7/8 当场关闭，最后一个“定向事件激活早于负载窗口”随后通过同步推迟
  `next_attempt_at` 修复并完成短 smoke。按计划没有追加第三次评审。

### 最终门禁证据

| 门禁 | 最终结果 |
|---|---|
| Windows compile | 通过 |
| 全量 EUnit | 124 tests，0 failures |
| 全仓 CT（无真实依赖环境） | 5 passed，71 个真实依赖/分布式 case 按 guard skip，0 failures |
| xref | 通过 |
| Dialyzer | 124 个模块完成 success typing 分析，0 条警告，命令通过 |
| `slg_all_release` | Windows 与 Linux 容器均组装成功；容器 `daemon -> ping -> stop` 返回 `pong` |
| store durable-delivery 真实 CT | 4/4 通过 |
| scheduler 真实 CT | 5/5 通过 |
| Gateway 二进制 WebSocket 真实 CT | 6/6 通过 |
| world 双 peer 故障 CT | 2/2 通过 |
| 具名节点 application CT | 8/8 通过 |
| Web 前端 | 4 files / 25 tests 通过，production build 通过 |
| 仓库内 web-test-client | 2 tests 通过，build 通过 |

空 schema `slg_stage13_empty_chain` 已从 0 前向迁移到 28；最终查询为
`COUNT=28, MIN=1, MAX=28, COUNT(DISTINCT)=28`，并核验 `websocket_deliveries` 的主键、唯一键、
claim/player 索引、外键和三个 CHECK。schema 被保留用于审计，没有 drop 数据库或卷。

候选 Compose 冷启动达到 `ready`，连接 2 logic、2 world、2 scheduler。双 scheduler 停止时
readiness 返回 503 且 `scheduler_nodes=0`，恢复后返回 200；Redis 停止时 readiness 返回 503，
MySQL 仍可读，Redis 恢复后返回 200；Gateway 冷重启约 6 秒恢复到 200。所有故障演练只作用于
`slg-stage13-candidate`，没有删除项目外文件或持久卷。

### 容量证据与明确偏差

- 最终工具接线短 smoke 通过：10/10 WebSocket，149/149 请求，0 error，p95=12.263 ms，
  p99=25.545 ms，实际 4.958/5 RPS；delivery received/sent/confirmed=4/4/4；4 个任务均在负载
  窗口完成，p95/p99=750.601 ms。
- 原计划 30 分钟正式运行已按用户指令缩短为 10 分钟。运行期间 Gateway 持续保持
  1000 sessions、2 scheduler、2 world ready，负载目标为 200 RPS，100000 backlog 始终存在。
  第 600 秒触发的 16 个任务全部 succeeded；终止连接时 16 条 delivery 中 11 条已 ACK、5 条仍在
  claim lease 内等待重放，0 failed。
- Ctrl+C 终止了外层 wrapper，Node 未落盘新的 JSON，因此这次没有可用于请求 p95/p99、精确实际
  RPS 和错误率验收的正式报告。该 10 分钟观察不等价于 1800 秒容量门禁，也不能声明正式容量通过。
  压测固定高位 namespace 随后已由 guard cleanup 清除并复核为 0；schema/volume 均保留。

因此，第 13 阶段的代码、真实功能/故障验证和候选演练已完成；**正式 30 分钟容量验收未执行**，
由用户明确改为 10 分钟观察。进入第 14 阶段前若仍要求原发布口径，唯一阻塞动作是重新执行默认
`ops/stage13/run-soak.ps1` 1800 秒门禁；当前不得把本次 10 分钟观察标记为通过。

### 唯一复审后续事项

增量复审新增一个非阻塞 P2：Gateway readiness 当前检查 scheduler 节点数，但不深探测 scheduler
自身 delivery-store 路径。常见共享 MySQL/Redis 故障已由 Gateway 本地 store readiness 拒绝，且
ACK 路径在异常时会安全失败并触发客户端重连；剩余风险是“仅 scheduler 的配置/路径漂移”可能在
节点仍注册时短暂显示 ready。影响范围为 durable delivery/ACK 可用性，不影响 MySQL 领域正确性。
该项进入第 14 阶段 readiness 聚合治理，本阶段不启动第三次评审。
