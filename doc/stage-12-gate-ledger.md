# 第 12 周开发门禁账本

## 环境预检

- Windows：OTP 29、rebar3 3.27 可用；使用独立 `REBAR_BASE_DIR=_build/windows`。
- Docker named pipe 在沙箱中被拒绝；本阶段未启动 Compose，也未创建或修改任何真实 schema。
- 首次沙箱内 rebar3 因 `inet_gethost : einval` 未进入编译，随后按许可在沙箱外执行；生成的
  `erl_crash.dump` 不属于产品变更。

## 模型与职责账本

- 实施：L4。跨 Partition 交接同时涉及 lease/epoch、task claim、transactional outbox、
  migration 与协议兼容，属于最高风险一致性切片。
- 唯一初审、P0～P2 修复、唯一增量复审及复审 P1 修复：均为 L4。实施已达到技能上限，无法再
  升一级；Review 与修复由独立代理串行执行，没有并发写入。

## 开发循环结果

| 切片 | 命令 | 结果 |
|---|---|---|
| 1 A* | `rebar3 compile`; `rebar3 eunit --module=slg_world_tests` | 通过，16 tests |
| 2/3 权威事务 | `rebar3 compile` | 通过；unused warning 已在后续输入修复 |
| 4 恢复/migration | `rebar3 compile`; `rebar3 eunit --module=slg_world_tests --module=slg_store_tests` | 通过，17 tests |
| 5 协议/Gateway | `escript tools/generate_protocol.escript` | 通过，生成物由 `.proto` 重建 |
| 5 协议 | `rebar3 eunit --module=slg_protocol_tests --module=slg_gateway_tests` | 通过，10 tests |
| 5 Gateway 增量 | `rebar3 eunit --module=slg_gateway_tests` | 通过，9 tests |
| CT 加载 | `rebar3 ct --suite apps/slg_world/test/slg_world_march_real_SUITE.erl` | suite 编译；无隔离依赖，4 cases 明确 skip，0 passed |

表中多模块 EUnit 的数字是 rebar3 实际报告，不把未执行模块推断为通过。开发代理未运行完整
EUnit、相关真实 CT、xref、Dialyzer、release 或 Compose；这些只能在范围冻结、唯一复审和
P0/P1 修复后执行一次稳定态门禁。

## 聚焦真实 CT 修复记录

以下三次运行是在工作流明确“从上一已验证基线克隆、只执行新增 migration”之前用于定位 MySQL
DDL 语义的诊断记录，不构成阶段 CT 门禁证据；其从空库演进并反复修复的旧隔离 schema 不得继续
复用。最终门禁必须改用 checksum 可信的只读 version 21 基线克隆。

- 协调者首次运行真实 CT 时在 suite init 的 migration 23 恢复校验失败：
  `migration_effect_mismatch=[player_foreign_key,city_foreign_key]`。
- 失败时 migration 23 的 `ALTER TABLE troops` DDL 已由 MySQL 提交，但
  `schema_migrations` 尚未记录 version 23；现有隔离 schema 正好处于“DDL 已提交、账本未记账”的
  中断恢复窗口。下次运行应先以 effect contract 确认既有 DDL，再补记账本，不重复执行 DDL。
- 根因是 013 创建的 player/city FK 没有显式 `ON DELETE`/`ON UPDATE`，MySQL
  `information_schema.referential_constraints` 将其报告为 `NO ACTION`；023 新增 world FK 与
  最终 026 的 world/active march FK 显式为 `RESTRICT`。已按真实 canonical 元数据区分两类动作。
- 协调者第二次运行聚焦真实 CT 时，migration 23 的恢复补账成功，随后 migration 25 因
  MySQL error 1832 在 `MODIFY world_id` 处失败。失败后隔离 schema 已记录 versions 1..24，
  `troops` 仍完整保持 23 形态：五个位置列可空且 `fk_troops_world` 仍存在；这证明该 ALTER
  原子失败，没有留下 25 的部分效果。
- 第三次聚焦 CT 验证“同一 ALTER 内 DROP 后同名 ADD”方案时，MySQL error 1826 表明重名检查
  仍先于同语句内的 DROP 生效。该 ALTER 同样原子失败，隔离 schema 仍是 versions 1..24 与
  完整 23 形态。
- 因 025 尚未发布，现将其收敛为只 DROP `fk_troops_world`；其 effect contract 要求五个位置列
  仍可空、world/active FK 均不存在且其余 23 不变量不变。新增 026 以单条原子 ALTER 收紧五列，
  重建 world FK 并新增 active march FK；完整 026 contract 校验最终列、索引、四个 FK 与 CHECK。
- 本轮遵循协调要求未重跑真实 CT；修复后的 migration 025/026 及其中断恢复路径仍待协调者在
  同一隔离 schema 验证。

## 唯一增量复审 P1 修复

- 复审确认显式 retry 已能为行军恢复任务重开 attempts 周期，但 running claim 因 worker
  中断而过期时仍保留耗尽计数，下一次 claim 会直接 failed。现由 `recover_tasks` 在
  `FOR UPDATE SKIP LOCKED` 行锁和实时 `claim_until` 条件共同 fence 下，仅为
  `world.march.arrive.v1` 与 `world.march.source_confirm.v1` 的耗尽计数归零。
- 非 march task 保留原 attempts；显式永久领域错误仍由 `retry_policy` 在上限进入 failed。
  本轮只补纯 EUnit，不运行真实 CT，也不处理复审 P2 worker 生命周期证明缺口。

## 真实依赖复现入口

从已验证、checksum 可信且 `schema_migrations` 最大版本精确为 21 的只读基线克隆一个 Stage 12
专用隔离 schema，并令 `SLG_STAGE12_SCHEMA` 与 `SLG_MYSQL_DATABASE` 完全相同。禁止传入空库、
开发者数据库、缺版本基线或已混入 22+ 的 schema：

```powershell
$env:SLG_REAL_DB_TESTS='true'
$env:SLG_STAGE12_SCHEMA='<clone_of_verified_v21>'
$env:SLG_MYSQL_DATABASE='<clone_of_verified_v21>'
rebar3 ct --suite apps/slg_world/test/slg_world_march_real_SUITE.erl
```

suite 只启动 `slg_store`，在 DDL 前验证版本精确为 1～21 且当前代码计算的 checksum 状态为
`pending`；随后要求实际新应用版本恰为 22～26，并且 case 只直接断言这五个版本。case 复用同一
schema，结束后清理各自 namespace；不会从空库运行 001～026、隐式生成全图或启动完整 world
bootstrap。

## 开发交接状态

五个内部切片代码完成。唯一 L4 初审发现的 terrain 全量加载、admission 时钟、行军 task
attempts 耗尽、migration effect contract、arrival task outbox 与恢复 CT 证明力问题均已修复；
最终聚焦命令记录如下：

| 修复验证 | 命令 | 结果 |
|---|---|---|
| 编译 | `rebar3 compile` | 通过 |
| Store retry/migration contract | `rebar3 eunit --module=slg_store_tests` | 通过，21 tests |
| World terrain/path budget | `rebar3 eunit --module=slg_world_tests` | 通过，18 tests |
| 静态差异 | `git diff --check 21e471a` | 通过 |

协调者发现旧开发 schema 的 migration 19 checksum 与当前文件不一致，因此拒绝把它提升为
基线；随后从当前 001～021 文件一次性建立 checksum 可信的只读 v21 基线，再克隆
`slg_stage12_incremental`。完整 suite 确认 `migrate/0` 只应用 22～26；五个 case 中四个业务/恢复
case 通过，`march_migrations` 因测试把 MySQL 为 `fk_marches_player` 自动创建的辅助索引漏算而
失败（期望 6、实际 7）。生产 schema 与 effect contract 均已成立；仅修正元数据断言后按失败
门禁及依赖范围在同一 v21 基线的新克隆库重跑该 case，1/1 通过；不重复已通过且生产输入未变化
的四个 case。Stage 13 的候选发布事项仍包括真实 world handler 双 peer 宕机接管与 outbox 到
在线连接 durable relay。

## 稳定态门禁

| 命令/检查 | 最终结果 |
|---|---|
| `rebar3 eunit` | Windows OTP 29；93 tests，0 failures |
| `slg_world_march_real_SUITE` | v21 克隆库只应用 22～26；完整运行 4/5 通过，唯一元数据断言修正后失败 case 1/1 通过 |
| `slg_applications_SUITE:distributed_typed_task_delivery` | Windows 具名节点；1 test passed |
| `rebar3 xref` | 通过 |
| `escript tools/generate_protocol.escript` | 生成前后 SHA-256 均为 `3F6C30D02D218EF70B88DBA8198420AFB6A04A824DDAB63AE9B499EEBBF73EA9` |
| `git diff --check` | 通过；仅 LF/CRLF 提示 |

Dialyzer、release、空库 001～026 和完整 Compose 拓扑按更新后的计划留到第 13～14 周候选/发布
门禁；本阶段没有修改 release 组装、启动顺序或拓扑。

门禁结束后从通过的最终 schema 提升只读 `slg_migration_base_v26`，只复制结构与
`schema_migrations` 账本；核对 26 个版本连续、最大版本 26、checksum mismatch 为空。两个
Stage 12 临时 schema 和旧 v21 基线已删除，默认开发 schema 未修改；Compose MySQL/Redis 保持
运行，供后续阶段按需复用。
