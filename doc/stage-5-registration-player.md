# 第五阶段：注册 Saga 与玩家进程

本阶段完成计划书第 5 周交付：默认世界角色初始化、可恢复注册 Saga、受监督玩家进程、
进程快照恢复、WebSocket 顶号和角色快照。MySQL 始终是权威状态；`global`/`pg`、进程内
快照和连接 PID 都只是可重建运行态。

## 注册契约与 Saga

`POST /v1/accounts/register` 沿用第 4 周请求体。账号名同时作为首个世界的角色名，避免在
角色改名规则尚未定义前扩大接口。服务端通过 HMAC 从 `command_id` 确定性派生不可预测的
`registration_id`，相同命令跨 logic 节点重放得到相同注册对象。

首次事务原子提交：

- 账号凭证；
- `processed_commands` 命令结果；
- 默认世界记录与 `registration_sagas` 起点；
- `account.registered` Outbox 事件。

随后 Saga 按 MySQL 状态推进：

```text
account_created -> birth_reserved -> completed
                \-> failed
```

- `birth_reserved` 使用账号 ID 和版本化世界配置稳定计算出生网格，唯一约束拒绝坐标冲突；
- `completed` 在一个事务中创建玩家、主城、四资源、五个固定建筑、初始部队和
  `player.created` Outbox；
- 任一步提交后响应丢失或节点退出，只需查询状态即可触发幂等恢复，无需重传密码；
- 不可重试的后置步骤错误持久化为 `failed` 和稳定的 `last_error_code`；
- 重放只读取现有结果，不重复创建对象或 Outbox 事件。

成功返回 HTTP 201。账号事务已提交但初始化依赖暂时不可用时返回 HTTP 202 和
`registration_status=pending`；不可重试的后置失败返回 HTTP 202 和
`registration_status=failed`。状态查询接口会依据 MySQL Saga 状态主动推进一次：

```http
GET /v1/registrations/{registration_id}
```

完成状态包含不带凭证信息的玩家/主城摘要。

## 玩家状态 owner 与恢复

`slg_player_session_sup` 为每个加载的角色启动一个 `transient` `gen_server`。worker 先取得
MySQL 中包含进程级 owner incarnation、UTC 到期时间和 epoch 的权威租约；同一 BEAM
实例内恢复会立即换 incarnation 并递增 epoch，使旧 I/O worker 的迟到写失效。续租失败或本地 monotonic
截止时间到期后立即停止服务，租约接管会原子递增 epoch。玩家 facade 只接收稳定
`account_id`/`player_id`；`global` 名称只是可重建的位置索引，Gateway 使用玩家服务 `pg`
成员做 rendezvous 路由。网络分区时无法取得有效租约的进程不能接受连接或命令。

玩家进程启动时在 MySQL 事务中加载玩家、主城、资源、建筑和部队快照。异常退出由
supervisor 重启并重新加载，禁止依赖 `terminate/2` 保存数据。连接 PID 仅用于顶号通知并由
monitor 清理，不写入 MySQL、Redis 或 ETS。

Gateway 连接认证后绑定 `player_id`。新连接成功绑定时，旧连接收到
`session.replaced.v1` 后以策略错误关闭。Gateway 的 `global` 会话定位独立于玩家 worker，
因此玩家进程恢复不会使旧连接逃逸顶号约束。

## Protobuf

`WsAuthResponse` 追加字段号 5 `player_id`，没有改变既有字段号。新增消息：

- `player.snapshot.request.v1` / `GetPlayerSnapshotRequest`；
- `player.snapshot.response.v1` / `PlayerSnapshotResponse`；
- `session.replaced.v1` / `SessionReplaced`；
- `ResourceSnapshot`、`BuildingSnapshot`、`TroopSnapshot`。

快照命令必须携带 8～64 字节的稳定 `command_id`。第 6 周已经在读取前增加服务端时钟
驱动且带 lease epoch fencing 的资源惰性结算，详见
[`stage-6-resource-settlement.md`](stage-6-resource-settlement.md)。

## Migration 与配置

前向 migration `007`～`013` 新增：

- `worlds`、`registration_sagas`、`players`、`cities`；
- `player_resources`、`city_buildings`、`troops`。

出生网格、默认世界、初始资源、建筑槽位和部队数量位于 `game.v1.json`，节点启动时校验：
出生间距必须覆盖 3×3 领地，资源初始量不得超过容量，资源类型和初始值必须完全匹配，
建筑槽位必须唯一。数值不是 transport 或 callback 常量。

## 验收

本地纯函数和 application 门禁：

```powershell
rebar3 compile
rebar3 eunit
rebar3 ct
rebar3 xref
rebar3 dialyzer
rebar3 as prod release -n slg_all_release
```

真实 MySQL/Redis、bcrypt、HTTP、WebSocket、Saga 和玩家恢复：

```powershell
docker compose run --rm --no-deps --entrypoint rebar3 `
  -e SLG_REAL_DB_TESTS=true -e SLG_BCRYPT_LOG_ROUNDS=4 `
  logic-a ct --sys_config config/sys.config `
  --suite apps/slg_account/test/slg_account_real_SUITE --verbose
```
