# 分布式测试矩阵

## 测试层级

| 层级 | 工具 | 目标 |
|---|---|---|
| 纯逻辑 | EUnit | Partition 映射、资源公式、校验、状态机、幂等判定 |
| 单节点集成 | Common Test | supervisor、玩家进程、MySQL/Redis adapter、task 恢复、协议 |
| 多节点集成 | Common Test distributed nodes | 路由、owner/epoch、跨区行军、接管、重复投递 |
| release smoke | `rebar3 as prod release` 产物 | 启动顺序、配置、节点发现、健康检查、优雅停止 |

## 必测不变量

- 一个 `partition_id` 同一 epoch 只有一个可提交写入的 owner。
- owner 接管后 epoch 单调递增，旧 owner 的迟到命令不能修改权威状态。
- 同一 `command_id` 或 `task_id` 重复任意次数只产生一次领域效果。
- 资源、建筑、部队、地块和 task 在进程/节点重启后可从 MySQL 恢复。
- Redis/ETS 被清空后可重建，且不会创建新的权威事实。
- 跨区行军在任一中断点恢复后处于一个合法状态，不会同时存在于两个 Partition。

## 测试结构

- suite setup：分配唯一 namespace，启动依赖和 Erlang nodes，应用 migration，等待集群就绪。
- case setup：创建最小账号、角色、world、Partition 与稳定 clock。
- action：提交带固定 ID 的命令，在指定阶段注入失败或重复。
- assertions：检查 facade 返回、MySQL 行、outbox、task、epoch、owner 和推送事件。
- teardown：停止测试节点，删除唯一 namespace 数据，确认无残留 worker。

## 等待与诊断

- 使用带 deadline 的 `eventually(Fun, Timeout, Interval)`；超时时输出最后观察值。
- 记录 node、PID 仅用于当次诊断，不用于跨重启断言；业务断言使用稳定 ID。
- 为并发测试记录随机 seed、命令顺序和注入点，确保可复现。
