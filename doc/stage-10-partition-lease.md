# 第 10 周：Partition lease、epoch fencing 与路由缓存

本阶段工作区实现 MySQL 权威 Partition lease、单调 epoch、写入 fencing 边界和 Redis
route hint。本文只记录当前实现与已执行证据；在聚焦 EUnit、真实 MySQL/Redis CT、双 peer
CT、独立 Review 和稳定态门禁全部结束前，不把第 10 周标记为已完成。

## 权威状态与事务不变量

`020_create_partition_leases.sql` 新增 `partition_leases`，以
`(world_id, partition_x, partition_y)` 为稳定主键。`owner_instance_id` 是每次 world application
启动生成的 64 字节十六进制 incarnation，不保存 PID、reference 或 monotonic timestamp；
`epoch`、`lease_until` 与 `version` 由 MySQL 权威保存，`lease_until` 只使用数据库 UTC 时间。

领取事务先用 `INSERT IGNORE` 幂等建立 epoch=1 的初始行，再以 `FOR UPDATE` 串行决定：

- 有效且同 owner：续期，不增加 epoch；
- 有效且不同 owner：返回可重试 `not_owner`；
- 已过期：最终接管 SQL 再匹配旧 owner/epoch/过期条件，并写入 `epoch + 1`；
- 续租：最终 SQL 同时匹配三元 ID、owner、epoch 与尚未过期条件。

第 10 周没有地块占用或其他领域写副作用。`partition_write_fence/3` 只验证写边界；第 11 周
加入领域事务时，领域变更的最后一条 SQL 仍必须在同一行锁事务中重复三元 ID、owner、epoch
和有效期条件，不能把先前验证结果当作可跨事务复用的授权。

## 监督、背压与失租

`slg_world_lease_manager` 位于 world supervision tree，由单一有界队列协调全部 Partition：

- 默认最多 4 个 lease I/O in-flight，pending 上限 128；
- 阻塞 MySQL/Redis 调用只在 `slg_world_lease_io_sup` 下的 temporary worker 执行；
- coordinator 同时记录 worker monitor 与 operation ref，迟到 result/DOWN 不会覆盖新 generation；
- Partition 重启产生新 generation，旧任务结果被忽略；coordinator/worker 终止时清理 timer、monitor
  与 temporary child；不在 `terminate/2` 阻塞释放 MySQL lease，依靠数据库到期恢复；
- 续租错误、worker DOWN 或本地 monotonic deadline 到期都会立即把投影降为 `read_only`；重新
  领取成功前，本节点 fail-fast 拒绝写边界。

现有 Partition 投影仍可只读查询。进程存在、服务发现和 Redis route 都不代表写 owner。

## Redis route hint 与恢复

MySQL acquire/renew commit 成功后才 best-effort `SET ... EX` 路由缓存。TTL 是数据库返回的
剩余整秒绑定节点内 `observed_at_ms`，在 Redis 写入前、写入返回后以及 manager 消费结果时
按 monotonic elapsed 向下扣减；每次扣减都把观察点 rebase 到同一个 Now，下一跳只扣新增耗时，
并再预扣 Redis query-timeout 安全窗。逐页 rebuild 的
每一行也从同一页查询前的保守观察点逐条老化；剩余时间耗尽时不再缓存或授予 write owner，
因此不会把旧 remaining 从当前时刻重新起算。Redis 失败不会回滚 MySQL、不会
增加 epoch。route value 使用带版本、固定宽度三元 ID/epoch 和长度前缀 owner 的二进制 codec。
`observed_at_ms` 只在同节点 store→world lease worker 返回链中使用，公开 route/rebuild
结果会移除该字段，不持久化也不作为跨节点路由数据。

cache miss、损坏值或 Redis 不可用时回查 MySQL 有效租约并 best-effort 回填。公开
`rebuild_partition_routes/2` 用稳定三元 ID keyset 和最多 500 行的页大小有界扫描 MySQL；
Redis 清空后可重复调用重建，不产生新的权威事实。即使 value 本身可解码，只要其中的
Partition ID 与请求 key 不一致，也按缓存污染处理并回查 MySQL。

## 测试覆盖

- `slg_store_tests`：领取/续期/接管纯决策、epoch 单调性、route codec、损坏/跨 Partition
  value、TTL 上限、cache miss/错误回查、可注入慢 Redis 和耗尽时禁止回填。
- `slg_world_tests`：真实 lease I/O supervisor/temporary worker/manager/Partition 生命周期，
  显式 clock 推进后的失租、worker DOWN、迟到 result 忽略，以及 manager 在 `rest_for_one`
  重启后重建 Partition 并重新领取。
- `slg_world_lease_real_SUITE`：migration 020、并发领取单胜、显式过期接管、旧 owner
  renew/fence 拒绝、DDL 已提交但版本未记录的恢复、错误同名表不得补记，以及两个受控
  `peer` 启动完整 world lease 主路径后争抢单一 owner、显式到期接管和旧 epoch fencing。suite 要求
  `SLG_STAGE10_SCHEMA` 与 `SLG_MYSQL_DATABASE` 相同，并使用 schema 派生 Redis namespace；
  不允许误用开发者默认 schema。

## 门禁账本

基线：`2efad961ac95758049c8e7432abdf48746aaf00d`，Windows，OTP 29，工作区阶段差异。

| 命令 | 范围/环境 | 结果 |
|---|---|---|
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 compile` | stage-10 production modules；最终监督顺序修正后执行 | 通过；无新增编译 warning |
| `rebar3 eunit --module=slg_store_tests --module=slg_world_tests` | Windows `_build/windows`，批准在沙箱外建立 test junction；最终监督顺序修正后执行 | 通过；14 tests，0 failures |
| `rebar3 ct --suite ...slg_world_lease_real_SUITE.erl --case partition_lease_migration,concurrent_acquire_single_winner,expired_takeover_fences_old_owner` | 现有 Compose MySQL/Redis；唯一 schema `slg_stage10_2efad96`；Linux `_build/stage10_linux` | 首次暴露 MySQL 8.4 将 `OCTET_LENGTH` canonicalize 为 `LENGTH`；修正 effect contract 后重跑通过，3 tests |
| `rebar3 ct --suite ...slg_world_lease_real_SUITE.erl --case dual_peer_single_owner` | 同一 schema/namespace；两个受控 peer | 通过；1 test |
| `rebar3 ct --suite ...slg_world_lease_real_SUITE.erl --case partition_lease_migration,concurrent_acquire_single_winner,expired_takeover_fences_old_owner,dual_peer_single_owner` | TTL/deadline 安全窗代码变化后的最终合并回归；同一隔离环境 | 通过；4 tests |
| `git diff --check` | 当前阶段差异 | 通过；仅报告 Git 的 LF/CRLF 提示 |
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 compile` | 初审 P1/P2 修复后的 production modules | 通过；无新增编译 warning |
| `rebar3 eunit --module=slg_store_tests --module=slg_world_tests` | 初审修复后的 Windows `_build/windows` 聚焦回归 | 通过；15 tests，0 failures |
| `rebar3 ct ... --case partition_lease_interrupted_version_recovery,partition_lease_drift_is_not_recorded,dual_peer_single_owner` | 复用 Compose；首次发现隔离 schema 已被先前阶段清理，重建同一 schema 后执行 | 两个 migration case 通过；dual peer 暴露测试 env 在 application load 时被默认值覆盖，修正后单独回归 |
| `rebar3 ct ... --case dual_peer_single_owner` | 同一隔离 schema；两个 peer 启动 store 与 world lease supervision 主路径 | 通过；1 test |
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 eunit` | 稳定态 Windows `_build/windows` 全量 EUnit | 通过，72 tests，0 failures |
| `rebar3 ct --suite apps/slg_world/test/slg_world_lease_real_SUITE.erl` | 稳定态；复用 Compose MySQL/Redis、唯一 schema `slg_stage10_2efad96` 和派生 Redis namespace | 通过，6 tests |
| `$env:REBAR_BASE_DIR='_build/windows'; rebar3 xref` | 稳定态 Windows `_build/windows` | 通过 |
| `git diff --check` | 稳定态当前阶段差异 | 通过；仅报告 Git 的 LF/CRLF 提示 |
| `DROP DATABASE IF EXISTS slg_stage10_2efad96` | Compose MySQL；稳定态 CT 完成后清理唯一隔离 schema | 通过；未触及默认开发 schema |

真实依赖 case 全部复用现有 Compose；此前清理后的同名隔离 schema 只重建一次，当前保留给
协调者的唯一增量复审与稳定态门禁，阶段收尾时统一删除。没有重启依赖、重建镜像
或启动完整拓扑。稳定态已执行并通过：完整 EUnit、相关 Stage 10 CT suite、xref 与
`git diff --check`。未运行：Dialyzer、release、完整 `rebar3 ct` 和 Compose 全拓扑；它们不在本阶段冻结预算内。

## Review 修复

独立初审的 2 个 P1 与 3 个 P2 已全部修复：route elapsed/TTL、world lease 主路径测试、
Redis key/value Partition 一致性、migration 020 中断恢复 contract，以及 world 对 store 内部
adapter 类型的跨应用耦合。`slg_store_api` 现在公开稳定 Partition route 类型与老化 facade，
world 内部和公开 API 只引用 `slg_world_map:partition_id()` 或 store facade 契约。

## 后续事项

- 增量复审曾记录的“manager 对有效 current job 陈旧结果缺少独立覆盖”描述已经过时；
  `lease_manager_rebased_route_and_stale_current_job_test` 已覆盖该路径，因此不再列为未覆盖事项。
- 仍保留两个不阻塞第 10 阶段的 P2：Redis TTL 进一步计入连接池 checkout 等待；拆分稳定公开
  route 与节点内 `observed_at_ms` lease result 类型。本轮不修复，也不得把它们解释为当前
  MySQL lease 权威或 epoch fencing 缺失。
- 唯一增量复审已经执行；其中重复 aging 的 P1 已按规则修复并加入聚焦回归，以上两个 P2 仅记录、
  不阻塞本阶段，也不在本轮继续扩展。
- 第 11 周领域写必须把 fence 合并进最终 mutation SQL，并覆盖事务等待期间 lease 到期。
- 第 13 周再统一验证 Redis 中断/清空后的全量 route 重建可观测性与容量指标。
