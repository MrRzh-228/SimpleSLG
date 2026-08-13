# 第 12 周：有界 A* 与可恢复跨 Partition 行军

## 可行性与冻结契约

基线 `21e471a` 已具备 Partition lease/epoch、typed task bus、有界 world command worker、
MySQL task claim 与 transactional outbox。第 12 周不改变 OTP application 边界：Gateway 只做
Protobuf/认证/有界路由，`slg_world_api` 是公开 facade，`slg_world` 拥有寻路与交接状态机，
`slg_store` 仍只暴露事务、task、outbox 与 lease adapter。

冻结请求为 `troop_id/world_id/start_x/start_y/target_x/target_y` 加 Envelope 原
`command_id/correlation_id`。服务端从 troop 行验证当前位置，客户端坐标不是写入依据。稳定 ID：

- `march_id = H("march", command_id)`；
- arrival task = `H("march-arrival", command_id)`；
- source-confirm task = `H("march-source-confirm", march_id)`；
- 重试、Gateway failover 和 scheduler 重投始终复用上述 ID。

不实现战斗、占领和中途拦截；目标可通行即允许到达。

## 权威状态机与事务

```text
idle troop @ source
  │ StartMarch：源 owner 最终 lease fence
  ▼
marching + arrival task(pending)
  │ arrival：目标 owner 最终 lease + scheduler claim fence
  ▼
awaiting_source_confirm + troop 唯一位置移到 target + confirm task
  │ confirm：源 owner 最终 lease + scheduler claim fence
  ▼
completed + troop idle @ target
```

StartMarch 在一个 MySQL 事务中锁定 `processed_commands/troop/target tile`，事务内使用
`SYSDATE(6)` 确定权威 `started_at/arrive_at`，写完整 path、march、arrival task、
`march.started` 与 arrival `task.changed` outbox，最后通过 JOIN `partition_leases` 把 troop
置为 `marching`。Gateway 排队、terrain I/O 和 A* 耗时不会被错误计入行军持续时间。
目标接收同时更新 march、troop 坐标和 arrival task 终态，并创建 confirm task；源确认同时更新
march、troop idle 和 confirm task 终态。最后 DML 均使用 `SYSDATE(6)` 重验 lease/claim，锁等待
期间过期的旧 owner 不可提交。Redis ZSet/ETS 不参与任何成功判定，丢失后由 MySQL task 扫描重建。

迁移 022～026 刻意拆成“march 表、troop 可空扩展、幂等回填、解除旧 world FK、非空/最终 FK
收紧”，避免 MySQL DDL 已提交但 migration 账本未写时无法恢复。022/023/025/026 的
`information_schema` effect contract 校验各阶段 canonical 全列、索引、FK 与 CHECK；024 的
条件 UPDATE 可安全重放。

阶段真实 migration CT 的输入不是空库，而是从已验证、只读的 version 21 schema 克隆出的专用
隔离 schema。suite 在任何 DDL 前要求 `schema_migrations` 精确连续为 1～21，并通过当前仓库
checksum 比对得到 `pending`；随后只允许 `migrate/0` 返回新应用的 `[22,23,24,25,26]`，case
也只直接断言这五个新增版本及其最终 effect。基线缺失、混入新版本或 checksum 不可信都会失败。

## 有界性与失败语义

- `marching.speed_units_per_second/max_search_nodes/max_path_length` 属于版本化游戏配置；完整 path
  和 `config_version` 持久化，客户端只插值展示。
- A* 只走四方向，山地/水域不进入 cost map；不可达返回 `unreachable`，搜索或路径超限返回
  `path_too_complex`。terrain SQL 使用从起终点包围盒扩张的窗口，返回行数与构图大小严格不超过
  `max_search_nodes`，最短路径点数先受 `max_path_length` 约束；窗口未覆盖全图时不把边界外潜在
  绕路误报为绝对不可达。terrain load、A* 与事务均在 command manager 的受监督 worker 配额内。
- command manager 默认 8 in-flight、128 pending；march task handler 最多 32 in-flight。Gateway
  world dispatcher 继续限制连接侧 worker 数，所有 world node 候选共享一次 monotonic 总 deadline。
- admission ACK 只表示 supervised worker 已接收，领域成功由 MySQL 终态决定。owner/claim 过期、
  MySQL 暂时失败或节点中断均返回 retryable；scheduler 用原 task claim 做 fenced retry。行军交接
  的明确瞬态错误到达 attempts 上限后使用原 task_id fenced 重开计数周期，不会静默进入 failed；
  坏 payload/永久领域错误仍按有限次数失败，避免无限热循环。
- commit 结果未知时以原 command/task ID 查询或重放；唯一约束与状态机保证最多一次领域效果。

## 五个内部切片

1. `slg_world_pathfinding`：地形 cost、不可达、search/path 上限和速度换算。
2. StartMarch 源事务：troop/坐标/目标校验、命令幂等、march/task/outbox、最终源 fence。
3. 目标接收与源确认：显式 `awaiting_source_confirm` 状态和两个 fenced task 事务。
4. 恢复：旧 epoch、重复 command/task、接管后重放与唯一 troop 位置 CT。
5. 追加 Protobuf、Gateway supervised route、MarchChanged outbox/协议边界。

## 相关 CT 集合

- `slg_world_march_real_SUITE`：`march_migrations`、`single_partition_replay`、
  `cross_partition_exactly_once`、`old_epoch_and_task_replay`、
  `claim_expiry_source_takeover_recovery`。最后一项覆盖 arrival/confirm claim 过期、source epoch
  接管和 attempts 周期重开；真实 admission ACK 后受监督 worker 中断的生命周期证明保留为
  唯一复审 P2，放到第 13 周双 peer 故障组合演练。
- `slg_applications_SUITE:distributed_typed_task_delivery`：复用 typed task 跨节点 admission/ACK
  基线；Stage 12 handler 同一总线按独立 task type 订阅。
- 第 13 周保留真实 world handler 双 peer owner 宕机/接管组合演练；本阶段真实 suite 已覆盖最终
  MySQL epoch/claim fence 和重放事实，不以 `pg` 或 Redis 作为权威断言。

## 明确边界

第 12 周 outbox 已可靠保存 `march.started/arrived/completed` 与 task 创建事件；在线 WS durable
relay、断线补推和完整观测指标按计划仍在第 13 周集成。这里的 Protobuf `MarchChanged` 只冻结
wire 契约，不把进程消息发送误当 outbox 消费 ACK。
