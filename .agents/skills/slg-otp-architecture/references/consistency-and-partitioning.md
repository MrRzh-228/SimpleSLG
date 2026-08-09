# 一致性与地图分区

## 地图映射

- 使用配置化的 `partition_width` 和 `partition_height` 将 `(world_id, x, y)` 映射为稳定 `{world_id, px, py}`。
- 坐标边界、负数处理和世界尺寸必须由纯函数定义并用 EUnit 覆盖。
- 实体记录保存 `partition_id`；迁移 owner 时不改实体 ID。跨 Partition 行军由源 owner 发起、持久任务驱动、目标 owner 幂等接收。

## 动态归属

- 权威归属记录至少包含 `partition_id`、`owner_node_id`、`epoch`、`lease_until` 和版本。
- owner 只能在 lease 有效且 epoch 匹配时提交写入。接管必须原子递增 epoch；旧 owner 的迟到写入必须被 fencing 拒绝。
- Redis 可缓存路由和租约状态，但权威 epoch/所有权必须有可恢复的持久记录。Redis 故障时允许降级、重查或暂停写入，不允许双 owner。
- 路由错误应返回可重试的 `not_owner` 和最新路由提示；调用方限制重试次数并保留原 `command_id`。

## 玩家状态

- 同一在线玩家的命令进入单个玩家 `gen_server`，避免资源、建造队列和部队状态的进程内竞争。
- 玩家进程启动时从权威存储加载最小状态，惰性结算资源，并重建 ETS 索引；进程退出前不得假定 `terminate/2` 一定执行。
- 跨玩家/跨 Partition 操作不使用分布式内存事务。拆为可幂等的状态机步骤，并为补偿或重试保存进度。

## 时间驱动状态

- 持久 deadline 使用 UTC wall-clock 时间；节点内超时测量使用 monotonic time。
- 资源结算公式为 `min(capacity, stored + rate * elapsed)`，同时原子更新资源数量和 `last_settled_at`。负 elapsed 视为零并记录时钟异常。
- 建造和行军任务包含稳定 `task_id`、聚合 ID、类型、deadline、payload version、状态、尝试次数和幂等键。
- MySQL 保存 `pending/running/succeeded/failed` 状态；Redis ZSet 只保存可重建的到期索引。
- task completion 由领域 owner 在事务中检查当前状态后执行；重复投递成功返回已有结果，不重复扣费或创建对象。

## 一致性等级

- 强一致：注册唯一性、资源扣减、建筑队列、部队状态、地块占用、Partition epoch、task 状态。
- 最终一致：在线列表、地图可视范围缓存、统计、日志和非权威推送。
- 可靠跨事务事件使用 outbox；消费者按 event/command ID 去重。
