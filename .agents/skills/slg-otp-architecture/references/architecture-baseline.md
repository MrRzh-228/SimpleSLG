# OTP 架构基线

## 总体拓扑

客户端先通过 HTTP 注册/登录，再通过认证后的 WebSocket 发送 Protobuf 游戏命令。`slg_gateway` 解码、认证并路由到玩家或世界公开 API；领域 application 串行化状态变化，通过 `slg_store` 持久化，并通过 outbox/事件推送结果。`slg_scheduler` 发现到期任务，将幂等命令投递给当前状态 owner。

地图按照稳定逻辑 Partition 划分。每个 Partition 在任一时刻只由一个持有有效 lease epoch 的节点写入；节点变化不改变 `partition_id`、坐标或实体 ID。

## OTP applications

| Application | 责任 | 允许直接依赖 |
|---|---|---|
| `slg_core` | ID、时间接口、错误、命令/事件信封、纯领域类型 | OTP 标准库 |
| `slg_protocol` | HTTP/Protobuf schema、编解码、版本兼容 | `slg_core` |
| `slg_store` | MySQL/Redis adapter、事务、migration、outbox | `slg_core` |
| `slg_account` | 账号、凭证、角色创建、登录用例 | `slg_core`, `slg_store` |
| `slg_player` | 玩家进程、城市、资源、城内建筑、部队入口 | `slg_core`, `slg_store` |
| `slg_world` | 地图、Partition、地块、世界建筑、行军 | `slg_core`, `slg_store` |
| `slg_scheduler` | deadline task 扫描、投递、重试、恢复 | `slg_core`, `slg_store` |
| `slg_gateway` | HTTP/WS、认证、限流、会话、路由 | `slg_core`, `slg_protocol` 与领域公开 API |

不要创建无边界的 `utils` application。通用代码只有在具有稳定语义且被多个 application 使用时才进入 `slg_core`。

## 公开接口

- 每个 application 通过少量 `*_api` facade 暴露同步查询、命令提交和订阅接口。
- facade 接受稳定 ID 和 map/record 类型，不接受内部 PID 或 callback message。
- 跨节点命令信封至少包含 `command_id`、`correlation_id`、`actor_id`、`target_id`、`partition_id`、`schema_version` 和服务端接收时间。
- 同步调用必须有超时和明确错误；可能耗时的操作采用接受命令后异步推送结果。

## 进程与监督

- 玩家动态 supervisor 管理在线玩家 `gen_server`；注册表只负责定位，不成为权威数据源。
- 世界节点为所承载的 Partition 启动受监督 worker；worker 获得 lease 后加载状态，失去 lease 后停止写入并退出或转只读。
- Scheduler worker 按 bucket/分片领取任务，投递领域命令，不直接修改玩家或世界聚合。
- 网络连接进程不持有权威领域状态；断线不应丢失已提交命令或任务。

## 演进边界

- MVP 不实现战斗、联盟、赛季和跨服，但这些模块未来通过公开命令/事件接入，不得直接共享内部 ETS 表。
- 首版允许单机多节点部署验证，生产编排平台另行决定；业务代码不得依赖固定主机名或节点数量。
