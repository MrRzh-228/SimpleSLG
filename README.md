# SLG Server

基于 Erlang/OTP 29 与 rebar3 的分布式 SLG 服务端。当前代码已完成项目计划第 1～7 周：OTP application 边界、数据访问基础、Cowboy Gateway、账号认证、可恢复注册 Saga、带 MySQL lease/epoch fencing 的受监督玩家进程、四资源离线惰性结算，以及持久 deadline task、Redis 到期索引和 Outbox 重试 worker。

## 环境要求

- Erlang/OTP 29
- rebar3 3.27 或更高版本
- Docker 与 Docker Compose（运行多节点环境时需要）

## 本地质量门禁

```powershell
rebar3 compile
rebar3 eunit
rebar3 ct
rebar3 xref
rebar3 dialyzer
rebar3 as prod release -n slg_all_release
```

构建指定 release：

```powershell
rebar3 as prod release -n slg_gateway_release
rebar3 as prod release -n slg_logic_release
rebar3 as prod release -n slg_world_release
rebar3 as prod release -n slg_scheduler_release
rebar3 as prod release -n slg_all_release
```

## 单机多节点环境

首先复制 `.env.example` 为 `.env` 并修改 Cookie 和数据库密码，然后执行：

```powershell
docker compose up --build -d
docker compose ps
```

拓扑包含一次性 `migrate` job、gateway、两个 logic、两个 world、两个 scheduler，以及 MySQL 和 Redis。`migrate` 使用 MySQL advisory lock 前向更新 schema，成功退出后业务节点才会启动；业务节点 readiness 同时校验 migration 版本和 checksum。各 BEAM 节点通过 `SLG_CLUSTER_SEEDS` 建立连接，通过受监督的 OTP `pg` scope 发现服务类型；这些结果只用于临时通信，不是任何业务归属的权威数据。

MySQL 和 Redis 只连接到 `slg-private` 容器网络，不向宿主机发布端口。需要调试时使用 `docker compose exec mysql ...` 或 `docker compose exec redis redis-cli`，不要临时绑定到所有网络接口。

开发环境关闭：

```powershell
docker compose down
```

不要使用 `docker compose down -v`，除非明确需要删除本地 MySQL 数据卷。

## 工程结构

- `apps/`：rebar3 umbrella 下的 OTP applications。
- `config/`：release 共用的运行配置。
- `ops/docker/`：开发节点镜像与启动脚本。
- `doc/adr/`：架构决策记录。
- `doc/project-implementation-plan.md`：完整项目实施计划书。

Gateway 默认监听 `127.0.0.1:8080`；canonical 认证接口、live/ready 和基础协议见 `doc/stage-4-auth-gateway.md`，注册与玩家恢复见 `doc/stage-5-registration-player.md`，资源结算见 `doc/stage-6-resource-settlement.md`，持久任务与 Outbox 调度见 `doc/stage-7-scheduler-task-outbox.md`。城市建筑、地图和行军能力继续按实施计划后续阶段交付。
