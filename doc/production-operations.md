# SLG production release 操作手册（第 14 周 S14-0～S14-3）

本文只覆盖生产发布物、Secret/数据库权限和 Scheduler 深度 readiness。第 13 周仅执行过约 10 分钟
压测观察，原计划 30 分钟容量验收尚未完成，因此本手册不把当前结果称为正式容量通过。

## 拓扑与暴露面

`docker-compose.production.yml` 构建五个独立 OTP release：Gateway、Logic、World、Scheduler 和
Migration。MySQL、Redis、BEAM 节点与 Gateway 均只在 `slg-private` 内部网络；宿主机仅绑定前端
`127.0.0.1:${SLG_PUBLIC_PORT}:8080`。前端 Nginx 同源代理 `/v1/`、`/v1/game/ws`、
exact `/health` 和 exact `/health/live`；`/health/ready` 与其他 `/health/` 子路径对外返回 404，
也不代理 `/metrics`。生产镜像使用多阶段构建，最终 Erlang 与 Nginx 容器均以非 root 用户运行。

数据库启动依赖固定为：MySQL healthy → MySQL-only `migrate` → `provision-db` 逐表授权
→ 业务节点。Redis 独立启动，migration 不读取 Redis Secret，也不依赖 Redis 健康；
业务节点自身仍会在 Redis 不可用时失败关闭。Gateway 可与其他业务节点同时启动，
只有 deep-ready 后 frontend 才启动。迁移或授权失败时业务节点不会启动。

## Secret 文件与配置矩阵

先复制 `.env.production.example` 到部署系统自己的环境文件，只修改文件路径和非 Secret 配置。
Secret 必须使用服务端仓库/build context 之外的绝对路径；仓库内 `/secrets/` 与真实
`.env.production*` 已同时从 Git 和 Docker context 忽略，example 文件例外保留。
生产 Compose 只允许通过 `ops/docker/compose-production.sh` 启动；该入口会在 Compose 解析、构建或
启动前验证六个变量各出现一次、路径存在且为绝对路径，并确认解析符号链接后仍位于服务端和 Web build context 之外。
Compose 模板本身还要求包装入口在校验后设置的非 Secret 哨兵，避免误用裸 `docker compose` 绕过预检。
Secret 值不得写入 env 文件、Compose、镜像、日志或 Git。每个文件只含一个值，建议权限 `0400`；
允许字符为字母、数字、点、下划线和连字符，长度 32～128。入口拒绝未知/重复 key、占位值、
直接 Secret 环境变量以及同时配置 `SLG_SECRET_DIR`/`SLG_SECRET_FILE`。

| 文件变量 | 容器 key | 使用方 | Secret |
|---|---|---|---|
| `SLG_COOKIE_FILE` | `SLG_COOKIE` | 全部 BEAM release | 是 |
| `SLG_MYSQL_ROOT_PASSWORD_FILE` | MySQL root `_FILE` | MySQL、provision job | 是 |
| `SLG_MYSQL_MIGRATE_PASSWORD_FILE` | `SLG_MYSQL_PASSWORD` | MySQL、migration | 是 |
| `SLG_MYSQL_APP_PASSWORD_FILE` | `SLG_MYSQL_PASSWORD` | Logic/World/Scheduler | 是 |
| `SLG_REDIS_PASSWORD_FILE` | `SLG_REDIS_PASSWORD` | Redis、Logic/World/Scheduler | 是 |
| `SLG_JWT_SECRET_FILE` | `SLG_JWT_SECRET` | Logic | 是 |
| `SLG_MYSQL_DATABASE` | 同名 | MySQL/业务节点 | 否，默认 `slg` |
| `SLG_SCHEDULER_READINESS_TIMEOUT_MS` | 同名 | Gateway | 否，默认 200 ms |

Cookie 写入非 root 用户的 `.erlang.cookie` 后会从子进程环境移除。应用启动时
`slg_core_runtime_config` 再按 `SLG_ROLE` fail-closed 校验角色、账号和必需 Secret，但只返回变量名与
错误类别，不返回值。

## 数据库账号边界

- `slg_migrate`：由 MySQL 首次初始化创建，用于串行 migration，拥有目标 schema 的 DDL/DML 权限。
- `slg_app`：由受 root Secret 保护的 `provision-db` 在 migration 完成后创建；对当前
  18 张业务表逐表授予 `SELECT, INSERT, UPDATE, DELETE`，对 `schema_migrations`
  只有 `SELECT`，无 schema-wide DML、DDL、GRANT OPTION 或全局权限。新增业务表时必须同步
  更新 `provision-db.sh` 授权清单。
- Gateway 不连接存储；Logic、World、Scheduler 必须使用 `slg_app`；Migration 必须使用
  `slg_migrate`。生产运行时会拒绝账号错配。

验证授权时使用管理员会话执行 `SHOW GRANTS FOR 'slg_app'@'%';`，并确认不存在
`database_name.*` DML，且应用账号写 `schema_migrations` 必须被拒绝。不得把认证信息写入
工单或日志。升级只允许向前执行已版本化 migration；当前阶段没有新增 migration，也没有 down
migration。回滚应用镜像前必须确认旧版本能够读取已升级 schema，禁止删除 schema 或 volume。

## 构建、配置检查与启动

在服务端仓库执行：

```text
sh ./ops/docker/compose-production.sh <production-path-file> config
sh ./ops/docker/compose-production.sh <production-path-file> build
sh ./ops/docker/compose-production.sh <production-path-file> up -d
```

部署前必须把所有 Secret 文件放在 Compose host 可读位置。不要使用
`.env.production.example` 中的示例路径作为真实凭据。常规停止不得附加 `-v`；本阶段不授权删除
任何已有 volume、schema 或项目外文件。

## Readiness 与告警

Gateway 内部 `/health/live` 只验证进程并保持低成本。内部 `/health/ready` 还要求 Account、World、delivery
admission 和 Scheduler 全部可用。Scheduler 候选来自 `pg`，Gateway 在同一个 monotonic 总 deadline
内并发调用 `slg_scheduler_api:readiness/1` 并把剩余时限传至 MySQL 驱动。单个 Gateway 任意时刻最多只有一批 probe，
每批最多 8 个候选；成功窗口保持不动，只有整窗失败才在失败缓存过期后轮转。成功结果缓存约 1 秒，失败结果缓存
约 250 ms，同一拓扑的并发请求不会重复 fan-out。Scheduler 只检查 delivery worker 与常数成本
`SELECT 1` MySQL round trip；delivery backlog 聚合不进入高频 readiness。至少一个候选健康才返回
`scheduler_ready=true`，错误正文不进入 health JSON 或 Prometheus label。

前端公开入口只代理 `/health` 和 `/health/live`；负载均衡器/容器编排必须在
`slg-private` 内部直接访问 Gateway `/health/ready`，不得通过公开 Nginx 探测。

`ops/production/alerts.yml` 只使用 Gateway `/metrics` 实际暴露的低基数聚合指标：
`slg_gateway_scheduler_nodes` 与 `slg_gateway_scheduler_ready`。告警分别覆盖无候选节点、有候选但深探
失败以及指标缺失。Scheduler 内部 gauge 暂无独立 scrape 入口，不能据此配置外部告警。

发布后从内部 Gateway 依次检查 `/health/live`、`/health/ready`，再从前端公开入口检查
登录、WebSocket 建连/重连和 durable delivery ACK。
若 readiness 失败，先区分服务发现为空与深探失败，再检查 BEAM 分布、Scheduler worker、MySQL
连接及 migration job；不得通过放宽 readiness 来绕过故障。
