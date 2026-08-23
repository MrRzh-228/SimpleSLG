# 第 14 周：生产发布账本与运行契约冻结

基线为服务端 `19c6f40d58b8d7453b6ab50b8c73686510f0ff5c`。第 13 周候选已经完成
durable delivery 的真实故障验证；其正式 30 分钟容量验收仍未执行，不能在本阶段改写为通过。

## 阶段成功条件

- 按职责构建可复现的 relx production release，使用多阶段、非 root 运行镜像；发布运行时不再
  依赖开发镜像的 `_build/default/lib/*/ebin`。
- production Compose 使用只读 Secret 文件、独立的 migration 与应用数据库账号，并让 migration
  job 在应用节点前完成；production 模式拒绝缺失、占位或过弱的 Cookie、JWT 与存储凭据。
- Web 静态文件由同源反向代理镜像提供，HTTP 与 WebSocket 都转发至 Gateway；入口有明确的缓存
  与安全响应头，私有 BEAM、MySQL、Redis 网络不直接暴露给浏览器。
- Gateway readiness 在一个有界总 deadline 内深探 scheduler 的 delivery worker 和 delivery-store
  健康；仅有注册节点不足以返回 ready。任一健康 scheduler 足以使该维度就绪。

## 明确不做

- 不新增玩法、HTTP/WebSocket/Protobuf 契约或数据库 migration，不改变 MySQL 权威、task claim、
  delivery ACK 与 Partition lease/epoch fencing 语义。
- 不将 Secret 写入镜像、Git、日志、Prometheus label、health JSON 或账本；不把 Compose 模板中的
  示例值当作可用于生产的默认值。
- 不把第 13 周 10 分钟观察表述为 30 分钟容量验收，也不删除既有 volume、schema 或项目外文件。

## S14-0 范围冻结与环境预检

实施等级为 L3：发布拓扑跨 relx、Compose、Secret 与 Gateway/Scheduler 两个 OTP application，
并涉及 readiness 安全收敛。后续初审/修复/唯一复审由协调者按不低于 L4 编排；本代理不提交。

L4 审查修复后最终范围为服务端 31 个、Web 3 个，共 34 个手写文件，影响
`slg_core`、`slg_store`、`slg_gateway`、`slg_scheduler` 四个 application。超出初始 25 文件阈值的
部分只用于修复 Secret 忽略/路径预检边界、MySQL-only migration、readiness 单飞、deadline 下传与监督树注册，未扩展业务契约。
仍按以下依赖顺序冻结内部切片：

1. **S14-1 发布物**：`.dockerignore`、`.gitignore`、`rebar.config`、`config/vm.args.src`、`ops/docker/Dockerfile.prod`、
   `ops/docker/entrypoint-prod.sh`、`ops/docker/provision-db.sh`、`ops/docker/compose-production.sh`、
   `docker-compose.production.yml`、
   `ops/production/alerts.yml`、`doc/production-operations.md`，以及 Web 仓库的 `Dockerfile`、
   `nginx.conf`、`.dockerignore`。
2. **S14-2 配置安全**：`apps/slg_core/src/slg_core_app.erl`、新增
   `apps/slg_core/src/slg_core_runtime_config.erl`、`apps/slg_core/test/slg_core_tests.erl`、
   `apps/slg_store/src/slg_store_api.erl`、`apps/slg_store/src/slg_store_pool.erl`、
   `apps/slg_store/src/slg_store_sup.erl`、`apps/slg_store/test/slg_store_tests.erl`、`.env.production.example` 与
   `doc/production-operations.md`。如需配置读取 timeout，只允许修改
   `apps/slg_gateway/src/slg_gateway_config.erl`。
3. **S14-3 readiness**：`apps/slg_gateway/src/slg_gateway_config.erl`、
   `apps/slg_gateway/src/slg_gateway_sup.erl`、
   `apps/slg_gateway/src/slg_gateway_scheduler_client.erl`、
   `apps/slg_gateway/src/slg_gateway_health_handler.erl`、
   `apps/slg_gateway/test/slg_gateway_tests.erl`、`apps/slg_scheduler/src/slg_scheduler_api.erl`、
   `apps/slg_scheduler/src/slg_scheduler_metrics.erl`、
   `apps/slg_scheduler/test/slg_scheduler_tests.erl`、`ops/production/alerts.yml` 与本账本。

开始时服务端既有无关工作区改动为 `.idea/misc.xml`、`SLG.iml`、
`doc/web-game-client-plan.md` 删除、`doc/web-test-client-plan.md` 删除和 `.zcode/`；均不得纳入。
受限 Windows sandbox 中 `rebar3 version` 因 `inet_gethost`/代理冲突失败并留下未跟踪
`erl_crash.dump`，权限不足时不得删除或纳入。OTP BEAM 为 17.0.3，Docker 为 29.7.2；
`slg-stage13-candidate` 的 gateway、logic、world、scheduler、MySQL、Redis 均处于 running。

## S14-2 Secret 与凭据拓扑契约

- production 启动前只从 `SLG_SECRET_DIR`（每文件一个值，文件名为受允许的 `SLG_*` key）或
  `SLG_SECRET_FILE`（严格 `KEY=value`）加载允许列表；空行和注释可忽略，未知键、重复键、非法
  键和值都会失败关闭。加载过程和报错不得打印值。
- Compose host Secret 必须使用仓库/build context 外的绝对路径；`/secrets/` 与真实
  `.env.production*` 同时从 Git 和 Docker context 忽略，example 例外。所有生产 Compose 命令必须
  经 `ops/docker/compose-production.sh`，在解析/构建/启动前对六个路径做唯一性、存在性、绝对路径和
  两个 build context 外的符号链接解析校验；Compose 模板要求校验后才设置的非 Secret 哨兵，裸命令失败关闭。
- 应用节点使用 `slg_app`，migration job 使用 `slg_migrate`；MySQL 首次启动只创建 migration
  用户，受 root Secret 保护的一次性 `provision-db` job 仅授予应用用户所需的 `SELECT/INSERT/UPDATE/
  DELETE`，`schema_migrations` 仅授 SELECT，不会让应用账号取得 schema-wide DML 或 DDL。
  Compose 固定按 MySQL → migration → provision → app 执行，确保逐表 GRANT 时表已存在。
- production role 要求 Cookie 至少 32 字节；Logic/World/Scheduler 另要求 MySQL、Redis 密码至少 32 字节，
  Logic role 还要求 JWT 至少 32 字节。已知 `replace-*`、`development`、`changeme`、`password`
  等占位模式一律拒绝。
  migration role 只读取独立 Cookie 与 migration MySQL 密码，不挂载、不校验、不依赖 Redis/JWT。
- 配置清单只记录 key、来源、是否 Secret 和经脱敏的值；日志与 health 仅记录通过/失败分类。

## S14-3 有界 Scheduler 深探契约

- Gateway 从 `pg` 取得 scheduler 候选仅是临时路由投影；每个候选通过
  `slg_scheduler_api:readiness/1` 回答，且必须同时满足 delivery worker `running=true` 与
  `SELECT 1` MySQL round trip 成功。MySQL 仍是 delivery 的唯一权威。
- 单个 Gateway 任意时刻最多一批 probe；同一批共享
  `SLG_SCHEDULER_READINESS_TIMEOUT_MS` 的 monotonic 总 deadline，并把剩余 budget 下传给 Scheduler
  与 MySQL 驱动；最多轮转选取 8 个候选。成功窗口保持不动，只有整窗失败才前进。成功缓存
  约 1 秒、失败缓存约 250 ms；首个健康结果返回后终止其余 probe，并在一个共享的
  25 ms cleanup budget 内 drain 邮箱，不再按候选数线性等待。
- Scheduler 深探只组合 delivery worker health 与常数成本 `SELECT 1` MySQL round trip；
  delivery backlog `COUNT/MIN` 只保留在低频内部 health，不进入 Gateway readiness。
- 0 个候选、超时、worker 不运行、store 错误或异常均为该候选 not ready；至少一个健康候选则该
  维度 ready。Gateway readiness 在深探失败时返回 HTTP 503，但 `/health/live` 仍为 200。

## 门禁账本

| 命令 | 范围/环境 | 结果 |
|---|---|---|
| `rebar3 version` | 仅环境预检；受限 Windows sandbox | 未通过：`inet_gethost`/代理冲突，产生未跟踪 `erl_crash.dump`，未删除 |
| `rebar3 compile` | L4 修复后聚焦编译 | 通过 |
| `rebar3 as prod release -n slg_migrate_release` | L4 修复后 MySQL-only migration release | 通过 |
| `docker compose -f docker-compose.production.yml config --quiet` | L4 修复后模板解析，使用非 Secret 已存在文件 | 通过 |
| `sh -n ops/docker/entrypoint-prod.sh ops/docker/provision-db.sh ops/docker/compose-production.sh` | L4 修复后 shell 语法 | 通过（Git for Windows `sh.exe`） |
| `sh ops/docker/compose-production.sh .env.production.example --check-only` | 外部 Secret 不存在时的 fail-closed 预检 | 通过：退出 64，未调用 Compose |
| `nginx -t` | 挂载修复后 Web `nginx.conf` 到已构建的非 root 镜像 | 通过 |
| migration CREATE TABLE 与 provision GRANT 清单对比 | 18 张业务表，排除 `schema_migrations` | 通过：18/18，无差异 |
| `rebar3 eunit -m slg_core_tests` | L4 修复后 Core Secret 契约 | 通过：20/0 |
| `rebar3 eunit -m slg_store_tests` | L4 修复后 MySQL-only supervisor | 通过：26/0 |
| `rebar3 eunit -m slg_gateway_tests` | L4 修复后单飞/缓存/候选上限 | 通过：27/0 |
| `rebar3 eunit -m slg_scheduler_tests` | L4 修复后常数成本 store probe 与 deadline 余量 | 通过：15/0 |
| `rebar3 ct --suite apps/slg_core/test/slg_applications_SUITE.erl --case all_applications_start` | 新增 readiness 协调器监督树启动 | 通过：1/0 |
| `npm test -- --run` | Web 当前完整测试 | 通过：7 files / 42 tests |
| `npm run build` | Web production build | 通过 |
| `rebar3 eunit` | 修复后服务端完整 EUnit | 通过：135/0；门禁首次发现并修正零参数 test seam 误发现后重跑 |
| `rebar3 ct` | 修复后完整 Common Test | 通过：5；按环境条件跳过 71 个真实 DB/分布式用例 |
| `rebar3 xref` | 修复后交叉引用 | 通过 |
| `rebar3 dialyzer` | 修复后类型门禁 | 通过：0 warning；首次发现并收敛 1 个 TEST-only 不可达分支后重跑 |
| 六个 `rebar3 as prod release -n ...` | Gateway/Logic/World/Scheduler/Migration/All | 全部装配通过 |
| server + Web production image build | L4 修复后的多阶段镜像 | 全部重建通过 |
| production Gateway image smoke | 非 root、文件 Secret、无外部服务 | 通过：live 200、ready 503、Scheduler 指标存在 |
| production Web image smoke | 非 root Nginx、首页/hash 资产/公开 ready | 通过：安全头存在、immutable 仅 hash、公开 ready 404 |

## L4 全量审查修复状态

| 等级 | Finding | 状态 |
|---|---|---|
| P1 | 仓库内 Secret 路径未从 Git/build context 排除 | 已修复：双 ignore + 仓库外绝对路径契约 |
| P1 | Scheduler readiness 按请求/候选放大且扫描 backlog | 已修复：单飞、双 TTL、8 节点轮转窗口、`SELECT 1` |
| P2 | Nginx 子 location 丢失安全头 | 已修复：所有自定义 Cache-Control location 显式添加 security headers |
| P2 | `slg_app` schema-wide DML 可写 migration 账本 | 已修复：migration 后对 18 张业务表逐表 DML，账本只读 |
| P2 | migration 不必要持有/依赖 Redis Secret | 已修复：MySQL pool + admission pool only |
| P3 | 稳定资产一年 immutable | 已修复：仅 Vite hash CSS/JS immutable，稳定资产 5 分钟重验证 |
| P3 | 账本验证状态滞后 | 已区分审查前已通过证据与修复后待运行门禁 |
| P2（唯一增量复审） | Secret 仓库外路径只靠约定 | 已修复：生产 Compose 包装入口在任何动作前 fail-closed 解析六个路径 |
| P2（唯一增量复审） | erpc deadline 后远端 MySQL 可继续使用默认 5 秒时限 | 已修复：剩余 budget 下传至 Scheduler、pool 准入和 MySQL 驱动 |
| P2（唯一增量复审） | 成功窗口仍轮转导致大集群 readiness 抖动 | 已修复：仅失败推进 cursor，并补状态断言 |

## 待完成事项

- S14-0 范围冻结、S14-1 发布物、S14-2 配置安全、S14-3 Scheduler 深度 readiness 与独立
  L4 全量审查及唯一增量复审已完成，上表初审 2 P1 + 3 P2 + 2 P3 与增量复审 3 P2 均已实现修复。修复后 compile、
  四个受影响 EUnit 模块、Compose config、shell `sh -n`、Nginx `-t` 与 18 表授权清单对比已通过。
  修复后完整 EUnit/CT/xref/Dialyzer、六 release、两套镜像重建与无数据卷的 Gateway/Web
  运行时 smoke 均已通过。全量 EUnit/Dialyzer 首次运行暴露的两个测试/类型 seam 已在本轮收敛并重跑通过。
- 空库 migration 链、升级/回滚、滚动重启和原定 1800 秒容量验收属于后续切片，尚未运行，不能
  宣称通过；本轮不会删除 volume、schema 或项目外文件。
