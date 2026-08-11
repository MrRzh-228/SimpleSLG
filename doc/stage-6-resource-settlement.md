# 第 6 周：四资源惰性结算

## 范围

本阶段完成木材、石料、铁矿和粮食的离线产出、容量截断、确定性时钟测试与玩家
lease epoch fencing。没有引入每秒 tick、资源消费协议、建筑成本或 `ResourceChanged`
推送；这些副作用在后续建造切片中以稳定 `command_id` 接入。

## 结算规则

每条 `player_resources` 记录保存整数 `amount`、`capacity`、`rate_per_second`、
`last_settled_at` 和 `version`。读取资源前按下式结算：

```text
elapsed = max(0, floor(now - last_settled_at))
amount' = min(capacity, amount + rate_per_second * elapsed)
```

- `now` 只来自服务端可替换 UTC clock，客户端时间不参与计算；
- wall clock 回拨时 `elapsed` 为 0，不扣减已持久化资源；
- 只推进完整秒数，保留 `DATETIME(6)` 中不足一秒的余量；
- 满仓和零产率资源仍会推进已消费的完整时间，避免未来容量或产率变化重复结算；
- `slg_player_resource` 同时提供纯消费校验，资源不足返回
  `insufficient_resources`，但本阶段尚未开放消费命令。

## 权威事务与 fencing

玩家 `gen_server` 串行编排 attach 和 snapshot，但不在 callback 内执行 MySQL。相同结算窗口的
请求合并到一个受监督的 temporary worker；每位玩家最多等待 32 个 I/O 请求，超限立即返回
可重试 `player_io_backpressure`。续租与结算共用同一条单飞通道，避免两个事务相互等待 lease
行；worker 崩溃通过 monitor 转换为可重试错误。

每次结算在一个 MySQL 事务中依次：

1. `FOR UPDATE` 锁定 `player_leases`，校验进程级 owner incarnation、epoch 和数据库时钟下的租约；
2. `FOR UPDATE` 锁定该玩家的四条资源记录；
3. 计算并更新数量、结算基点和版本；
4. 在事务闭包返回前再次用 MySQL 时钟校验已锁定的 owner、epoch 和有效期；
5. commit 成功后才替换进程内快照并回复所有合并请求。

lease 在等待资源锁期间到期时，步骤 4 返回 `not_owner` 并回滚步骤 3。接管会递增 epoch；
旧 owner 的迟到结算在步骤 1 或步骤 4 返回可重试 `not_owner`，不能修改资源；
同一 BEAM 内的玩家进程恢复也会生成新 incarnation 并递增 epoch，不复用旧 worker 的写权限；
玩家进程收到该结果后立即退出并清理 `global` 位置。MySQL 是权威状态，Redis/ETS
不参与资源正确性。

## 协议与幂等

现有 `player.snapshot.request.v1` 在返回 `PlayerSnapshotResponse` 前执行结算，因此没有新增
或修改 Protobuf 字段号。重复快照依赖 `last_settled_at` 和行锁实现自然幂等，不会重复产出；
`command_id` 继续原样回传用于请求关联。

## Migration 与验证

前向 migration `015_enforce_resource_capacity.sql` 增加数据库约束
`amount <= capacity`。真实 MySQL Common Test 使用注入 clock 显式验证：

- 离线产出和容量截断；
- 同一时刻重复读取不改变数量或版本；
- 玩家进程退出后从 MySQL 恢复且不重复结算；
- 新 epoch 接管后旧 epoch 写入不改变权威资源行；
- 结算等待资源锁并跨过 `lease_until` 后，末尾 fencing 回滚全部更新；
- 慢 I/O 下 owner callback 仍可响应、请求只启动一个 worker、超限请求被背压；
- settlement worker 崩溃后等待者收到可重试错误，owner 可继续从 MySQL 恢复服务。
