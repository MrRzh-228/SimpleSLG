# 第 11 周：世界要塞、地块占用与完成任务

本阶段实现 `fort` 的最小纵向切片：认证后的 WebSocket 命令、世界写 facade、受监督有界
I/O、MySQL 权威事务、持久 deadline task、可靠 outbox，以及完成回调的幂等与 fencing。
范围不包含行军、战斗、领地扩张或通用世界建筑系统。

## 权威事实与规则

- migration 021 新增 `world_buildings`。`UNIQUE(world_id, x, y)` 是地块占用的最终并发裁决；
  Redis 和 ETS 不保存占用权威事实。
- 建造类型、资源成本和时长来自 `game.v1.json` 的 `world_buildings.fort`，transport 和
  scheduler callback 不硬编码数值。
- 初始领地只依据已持久化主城坐标判定 3×3 范围；主城所在格不可建造。本阶段没有发明
  领地扩张状态。
- 服务端校验世界坐标/Partition 映射、tile 存在且可通行、玩家世界与主城、空闲建造队列、
  资源和配置。资源先按旧 `rate_per_second` 与 `last_settled_at` 惰性结算，再扣费；wall clock
  回拨时保留旧结算水位。

## 开始事务、幂等与最终 fence

`StartWorldBuild` 必须携带稳定 `command_id`。repository 在一个 MySQL transaction 中：

1. 插入并锁定 `processed_commands`，校验 command type、owner 与 request hash；已有结果直接重放；
2. 锁定城市作为玩家世界建造队列 mutex，并锁定 tile 与资源行；
3. 结算并扣除资源，插入 task、`TileChanged`/`TaskChanged` outbox 和命令结果；
4. 以事务最后一条 mutation 执行 `INSERT world_buildings ... SELECT partition_leases`，内联匹配
   `owner_instance_id`、`epoch` 和 `lease_until > SYSDATE(6)`。这里使用执行时钟而不是 MySQL
   statement timestamp，保证等待 lease 行锁期间自然到期也会被最终 DML 拒绝。

最终谓词不满足时返回可重试 `not_owner`，整个事务回滚，所以不会遗留扣费、task、command
结果或 outbox。commit 结果未知时，调用方用相同 `command_id` 重试；MySQL 中的结果决定响应，
不会重复扣费。相同地块的竞争由唯一键保证只有一个占用成功。

## 完成事务与恢复

`world.fort.complete.v1` 使用 `slg_core` 的稳定 typed task contract。scheduler 对同类型候选做
共享总 deadline 的有界同步 admission；每次最多探测 32 个候选，并按稳定 task ID 与 claim
attempt 轮转窗口，十次尝试覆盖计划支持的最多 320 个领域 handler；超限会在订阅、dispatch 与
health 中显式暴露。world handler 根据 payload 的 Partition 只在本地当前 write owner 上 ACK，
非 owner、无效 payload、背压或 worker admission 失败都显式拒绝，由 scheduler 使用原 claim
执行 fenced retry。logic/world 不加载或依赖 scheduler 应用。Redis ZSet 只加速到期发现；丢失
后由 MySQL active task 重建。

完成事务锁定 building/task；已完成且 `completed_task_id` 相同则返回既有结果，不再写效果或
事件。首次完成先准备两条 outbox，最后使用一条 multi-table UPDATE 同时把 building 与 task
转为终态，并内联匹配：building/task ID 与状态、到期时间、scheduler claim owner/有效期，
以及当前 Partition owner/epoch/lease 有效期。事务等待期间任一 lease/claim 过期或 owner 接管
都会拒绝最终 mutation 并回滚事件。未确认的 running claim 到期后仍由 MySQL 扫描恢复。

阻塞数据库 I/O 只运行在 `slg_world_command_io_sup` 的 temporary workers。公开入口是
`slg_world_api`，不暴露 PID、内部消息形状或 store 内部 adapter。

## 协议与事件交付边界

`.proto` 兼容追加 `StartWorldBuildRequest/Response`、`WorldBuildingSnapshot`、`TileChanged` 和
`TaskChanged`，生成文件由 `tools/generate_protocol.escript` 产生，没有手工修改。gateway 保留
同一 command ID 跨 owner 提示重试，并把异步结果编码为原关联 ID 的响应。

当前可证明的客户端边界是：命令响应 + MySQL transactional outbox。开始和完成各原子写入
一条 `tile.changed.v1` 与一条 `task.changed.v1`；现有 outbox worker 可可靠重试投递到内部事件
总线。但是仓库尚无带 durable ACK/游标的 WebSocket 订阅 relay，因此本阶段**不承诺**客户端
实时推送或断线补发；新增 Protobuf 事件是后续 relay 的兼容契约，不应被描述为已经实时送达。

## Migration 021 effect contract 与中断恢复

migrator 对 version 21 检查全部列、类型/null/default/extra、主键、三个唯一索引、两个普通索引、
两个外键及五个 CHECK 的语义。DDL 已存在但 `schema_migrations` 没有版本记录时，只有完整 contract
匹配才补记；同名漂移表必须失败，不会通过 `CREATE TABLE IF NOT EXISTS` 被误记成功。migration
只前向新增，没有改写 019/020。

## 聚焦验证账本

基线：`d108d56b16625c28f5fad31532e59525efaea8e0`；Windows OTP 29；独立
`REBAR_BASE_DIR=_build/windows`。

> 2026-08-13 唯一初审发现 2 项 P1 与 3 项 P2，Stage 11 已退出稳定态。下表前序结果仅是
> 历史开发证据，不再构成“阶段完成”声明；修复后的 compile、受影响 EUnit、聚焦 CT 与
> `git diff --check` 必须重新记录，完整门禁需等范围冻结与复审结束后由协调者统一执行。

| 命令/检查 | 结果 |
|---|---|
| `escript tools/generate_protocol.escript` | 通过；由 `.proto` 重新生成 `slg_protocol_v1_pb.erl` |
| `rebar3 compile` | 通过；Stage 11 production modules 编译成功 |
| `rebar3 eunit --module=slg_core_tests` | 12 tests，0 failures |
| `rebar3 eunit --module=slg_protocol_tests` | 9 tests，0 failures |
| `rebar3 eunit --module=slg_world_tests` | 最终差异 15 tests，0 failures；覆盖规则、时钟回拨及监督恢复 |
| `rebar3 eunit --module=slg_scheduler_tests` | 最终差异 4 tests，0 failures；覆盖 task-type 隔离路由 |
| `rebar3 eunit --module=slg_store_tests` | 最终差异 15 tests，0 failures |
| `rebar3 eunit --module=slg_gateway_tests` | gateway 差异形成后单模块 12 tests，0 failures；之后 gateway 文件未变化 |
| `rebar3 eunit --module=slg_player_tests` | 环境中约 546 秒无输出后被中断；没有记为通过。该模块没有 task handler 用例，改动契约由 compile 与 scheduler 定向用例覆盖 |
| `docker compose up -d mysql redis` | 经协调者授权，只启动既有真实依赖；未重建镜像、未启动全拓扑，收尾不额外停止服务 |
| 首次 Stage 11 full suite | 新 schema 未授权给既有 `slg` 用户，init 返回 MySQL 1044；7 case 全部跳过、0 通过，修正环境输入后才重试 |
| 授权后 `rebar3 ct --suite ...slg_world_build_real_SUITE.erl` | 唯一 schema/Redis namespace；5 tests 通过，2 tests 因 `make_due` 夹具违反时间 CHECK 失败 |
| `rebar3 ct ... --case duplicate_completion,old_epoch_new_owner` | 只修正夹具同时前移 started/finish 时间后，两个失败 case 通过；与未变的前 5 个共同形成 7/7 证据 |
| `DROP DATABASE slg_stage11_d108d56` | 通过；唯一隔离 schema 已清理，未触及默认开发 schema；MySQL/Redis 服务保持运行 |

唯一初审修复后的追加证据（仍处于开发态，未运行完整门禁）：

| 命令/检查 | 结果 |
|---|---|
| `rebar3 compile` | 修复后通过 |
| `rebar3 eunit --module=slg_core_tests` | 13 tests，0 failures；含 `territory_radius=1` 与成本资源键反例 |
| `rebar3 eunit --module=slg_scheduler_tests` | 4 tests，0 failures；typed task 隔离与 admission ACK |
| `rebar3 eunit --module=slg_world_tests` | 15 tests，0 failures |
| `slg_world_build_real_SUITE` 首轮修复验证 | 10 passed，1 failed；失败揭示 MySQL `UTC_TIMESTAMP()` 是 statement timestamp，completion 等待 lease 行锁期间 claim 到期仍可能提交 |
| 同 suite `completion_fences_expired_claim` 单 case | 最终 DML 改用执行时钟 `SYSDATE(6)` 后 1/1 passed；未重复已通过的 10 case |
| `slg_applications_SUITE:distributed_typed_task_delivery` | peer 显式共享 cookie 后 1/1 passed；覆盖远端 PID、logic/world 类型隔离与双 world owner admission 接管 |
| `DROP DATABASE slg_stage11_d108d56` | 修复验证结束后再次清理唯一同名 schema；Compose MySQL/Redis 保持运行 |
| P1 增量 `rebar3 compile` | 共享 dispatch/cycle deadline、轮转窗口与 watchdog 修复后通过 |
| P1 增量 `rebar3 eunit --module=slg_core_tests` | 15 tests，0 failures；32 卡住 handler 不累加完整 timeout，第 33+ owner 在下一 attempt 命中 |
| P1 增量 `rebar3 eunit --module=slg_scheduler_tests` | 6 tests，0 failures；原 claim retry、cycle 超时释放 busy 并可启动下一轮 |

修复后 suite 源码覆盖 11 个真实依赖场景：migration 021 完整表中断补记与漂移拒绝、不同
玩家同 tile 并发、command_id 跨 actor/hash 冲突与提交结果重放、重复完成、completion 最终
mutation 等待期间 lease/claim 到期、真实 scheduler → typed bus → world owner → completion、旧
epoch/新 owner fencing，以及 Redis task index 重建。首次真实运行的 10 个通过 case与修复后单
失败 case 合并构成当前输入的聚焦证据；完整阶段门禁仍须等待范围冻结和唯一复审结论。

原七个 case 尚未覆盖 migration 021 漂移拒绝、不同玩家同 tile、command_id 跨 actor/hash、
completion 等待期间 claim 失效，以及真实 scheduler → typed bus → world owner → completion。
这些证据已在本轮修复中加入测试源码，但必须以修复后唯一隔离 schema 的实际结果为准；在结果
记录与稳定态门禁完成前，第 11 周完成门槛仍未满足。

本轮修复不运行完整 EUnit/CT、xref、Dialyzer、release 或全拓扑；只运行开发态聚焦门禁。

## 稳定态门禁

范围冻结后，实施与唯一复审代理均已结束；初审 P0--P2 与复审 P0/P1 已修复。以下命令在
相同最终输入上各执行一次：

| 命令/检查 | 环境与结果 |
|---|---|
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 eunit` | Windows OTP 29，82 tests，0 failures |
| `rebar3 ct --suite apps/slg_world/test/slg_world_build_real_SUITE.erl` | 复用既有 Compose MySQL/Redis；唯一 schema `slg_stage11_d108d56` 与派生 Redis key；11 tests passed |
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 ct --suite apps/slg_core/test/slg_applications_SUITE.erl --case distributed_typed_task_delivery --sname slg_stage11_typed2 --setcookie slg-stage11-cookie` | Windows 具名节点；1 test passed，验证 typed contract 跨节点投递，不以此替代真实 world peer 接管 P2 |
| `escript tools/generate_protocol.escript` 连续生成哈希比较 | 生成成功且 `slg_protocol_v1_pb.erl` SHA-256 保持 `63E6AD4E6577654F2BBD5D8CD327119AC2B788D7807E52FF0E19D47D34DE58D6` |
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 xref` | Windows OTP 29，通过 |
| `git diff --check` | 通过；仅报告 Git LF/CRLF 提示 |
| `DROP DATABASE IF EXISTS slg_stage11_d108d56` | 通过；仅删除阶段隔离 schema，Compose MySQL/Redis 保持运行 |

## 已知风险与后续门禁

- 唯一增量复审的非阻塞后续事项：当前双 peer typed-bus case 使用可编程 test handler，真实
  `slg_world_build_task_handler` + MySQL lease 接管证据留待第 13 周分布式故障 CT 补齐（P2）；
  `SYSDATE(6)` 最终 SQL 形成后的完整 Stage 11 聚焦 suite 已在上述稳定态门禁通过；completion
  锁等待 case 的固定短等待应改成“已进入最终 DML”的确定屏障，避免慢环境抖动（P3）。
- migration contract、MySQL `ROW_COUNT()` 的多表 UPDATE 语义、行锁等待后的最终 lease 谓词和
  Redis 重建已有上述真实 CT 证据；后续改动这些路径时必须保留对应回归。
- 客户端事件实时 relay/断线恢复不属于本次已完成边界；若后续实现，必须在 outbox 投递之后
  建立可证明的连接订阅和可靠性语义，不能绕过 MySQL outbox。
- 不得在补门禁时扩展第 12 周行军、A*、跨 Partition 到达或领地扩张。
