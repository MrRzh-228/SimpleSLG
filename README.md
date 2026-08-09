# SLG Server

基于 Erlang/OTP 29 与 rebar3 的分布式 SLG 服务端。当前代码完成项目计划中的第一阶段：OTP application 边界、监督树、release 配置和单机多节点开发拓扑。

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

拓扑包含 gateway、两个 logic、两个 world、两个 scheduler，以及 MySQL 和 Redis。各 BEAM 节点通过 `SLG_CLUSTER_SEEDS` 周期性发现其他节点；该发现结果只用于临时通信，不是任何业务归属的权威数据。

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

第一阶段不会连接 MySQL/Redis、启动 HTTP 监听或实现游戏功能；这些能力按实施计划后续阶段逐步交付。
