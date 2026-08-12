# 第 7 周：持久 Deadline Task 与 Outbox 调度

本阶段完成 MySQL 权威任务状态、Redis 到期索引、受监督 scheduler worker，以及
Outbox 的 claim、发布和重试路径。任务和事件都不把权威状态放在 timer、ETS 或
Redis 中，节点重启、Redis 清空和 scheduler 接管后可以从 MySQL 恢复。

## Task 状态与边界

`tasks` 表保存 `task_id`、`task_type`、聚合标识、`deadline`、JSON payload、
`payload_version`、`attempts`、`max_attempts`、`claim_owner` 和 `claim_until`。
状态机为：

```text
pending -> running -> succeeded
                   -> pending（有余量时指数退避）
                   -> failed（达到最多 10 次）
```

`slg_scheduler_api:schedule_task/1` 先在 MySQL 提交任务，再 best-effort 写入
`slg:tasks:deadline:v1` ZSet；Redis 写入失败不会回滚权威任务。每个 worker cycle 都会
有界扫描 MySQL 到期任务，并与 ZSet 候选交替合并后使用 MySQL `FOR UPDATE` 原子领取。
因此 Redis 丢键、重启或事务内 `enqueue_task/2` 尚未建索引都不会饿死权威任务；扫描结果
会补偿 ZSet，`rebuild_task_index/0` 可重建全部未完成任务索引。

任务 claim 的 owner 是 scheduler BEAM incarnation 字符串，不是 PID。handler 收到
`{slg_task, Task}` 后必须携带 `scheduler_owner_id` 调用：

```erlang
slg_scheduler_api:complete_task(TaskId, OwnerId, Result)
slg_scheduler_api:retry_task(TaskId, OwnerId, Reason)
```

claim 过期后旧 owner 的完成或重试会返回 `not_owner`，新 owner 可以重新领取。
重试使用有上限的指数退避，默认最多 10 次；超过上限进入 `failed`，不会产生
无限 mailbox 或不可恢复 timer。

## Outbox 发布

`outbox_events` 在领域事务内写入；scheduler worker 用持久 claim lease 领取待发布
事件，并选择一个通过 `slg_scheduler_api:subscribe_events/1` 注册的 relay handler。`pg`
发送仅表示临时可见，worker **绝不**因此写回 `published_at`；handler 必须先提交自己的
持久副作用，再用 event 中的 `outbox_owner_id` 调用 `ack_outbox_event/2`。确认 SQL 会再次
校验 owner 和未过期 lease。handler 在发送后崩溃、网络隔离或迟到确认时，事件保持未发布
并在 lease 到期后按同一 `event_id` 重投，所以 handler 必须按 `event_id` 幂等。没有 handler
时事件保持待确认而不因临时无订阅者被标记失败。

事件发布是 at-least-once，不把 `pg` 成员视为业务归属权威；`pg` 只负责当前 BEAM
进程发现，节点重启后成员自动清理。

## 验证

```powershell
rebar3 compile
rebar3 eunit
rebar3 ct
rebar3 xref
rebar3 dialyzer
rebar3 as prod release -n slg_all_release
```

真实依赖测试使用 `SLG_REAL_DB_TESTS=true`，覆盖任务领取/接管、Redis 索引缺失但 MySQL
持续有候选时的恢复、Outbox relay 在 ACK 前崩溃后的重投，以及迁移 DDL 已提交但版本记录
缺失的恢复。

第 8 周在此基础上接入城市建筑队列；本阶段不提前实现建筑、地图或行军领域规则。
