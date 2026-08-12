# SLG 服务端仓库协作规则

## 项目目标

- 使用 Erlang/OTP 29 构建 MMO-SLG 服务端基础框架，采用“分布式节点 + 世界地图分区”架构。
- MVP 包含账号与角色注册登录、部队行军、城内建筑、世界地图建筑、木材/石料/铁矿/粮食产出。
- 战斗、联盟、赛季、跨服与付费不属于 MVP；设计公共边界时允许扩展，但不得提前实现。

## 技术基线

- 使用 Erlang/OTP 29、rebar3、MySQL、Redis、ETS、HTTP、WebSocket 和 Protobuf。
- MySQL 保存权威持久状态；Redis 仅用于缓存、路由、租约、幂等辅助和调度加速；ETS 仅保存可重建的节点内热状态与索引。
- HTTP 承载注册和登录；认证后的游戏命令与事件推送使用 WebSocket 二进制 Protobuf。
- 只通过 rebar3 管理依赖、编译、测试、静态检查和 release。不要添加 Mix、裸 `erlc`、Make 或 IDE 专属的正式构建入口。
- 不要猜测第三方库版本。修改依赖前检查 OTP 29 兼容性、维护状态和 `rebar.lock`，并说明引入理由。

## 目标 OTP 应用边界

- `slg_core`：标识、时间、错误、命令/事件信封等无基础设施领域类型。
- `slg_protocol`：HTTP/Protobuf 契约、编解码和协议版本兼容。
- `slg_gateway`：连接、认证、限流、会话和路由；不承载游戏规则。
- `slg_account`：账号、凭证、角色创建与登录流程。
- `slg_player`：在线玩家进程、城市、资源、建筑和部队入口。
- `slg_world`：地图地块、逻辑 Partition、世界建筑、行军与分区归属。
- `slg_scheduler`：持久 deadline task 的发现、投递、重试与恢复。
- `slg_store`：MySQL/Redis adapter、事务边界、migration 与 outbox。

保持依赖从接入层指向领域公开 API，再指向存储 adapter。禁止跨应用调用对方内部模块，禁止形成循环依赖。新增或重划应用边界时使用 `$slg-otp-architecture`。

## OTP 与并发规则

- 所有长生命周期进程必须位于 supervision tree。除短生命周期、受控并可监视的并发任务外，不直接使用 `spawn`。
- 每位在线玩家由一个受监督的 `gen_server` 串行处理玩家命令；进程可缓存状态，但成功响应前必须满足对应的持久化一致性要求。
- 每个地图逻辑 Partition 只有一个具备有效 lease epoch 的写入 owner。旧 owner、过期 epoch 或租约丢失后的写入必须被拒绝。
- 不持久化 PID、node-local reference、monotonic timestamp 或 ETS table identifier。跨节点消息只携带稳定 ID、版本和可序列化数据。
- 公开 OTP API 使用稳定 facade；不要让调用方依赖 `gen_server` 消息形状或内部进程注册名。
- 使用 UTC wall-clock deadline 持久化跨重启时间；使用 monotonic time 测量节点内耗时。业务代码通过可替换 clock 获取当前时间。

## 数据与状态规则

- 账号、资源扣减、建筑状态、部队状态、地块占用和任务状态的关键变更在 MySQL 事务中完成。
- Redis 丢失或重启不得造成权威状态丢失；ETS 必须能够从 MySQL/Redis 投影重建。
- 所有外部命令包含稳定 `command_id`；任务投递、完成回调和重试必须幂等。
- 跨事务边界发布可靠事件时使用 transactional outbox。不要在数据库事务成功前发布不可撤销事件。
- 资源产出按 `last_settled_at` 到服务端当前时间的差值惰性结算，并应用容量上限；禁止为每位玩家每秒更新资源。
- 建造和行军使用持久任务记录。MySQL 是任务状态权威，Redis ZSet 只加速到期任务发现。
- 地图坐标稳定映射到逻辑 Partition；节点扩缩容只改变 Partition owner，不改变坐标或对象 ID。

## 协议与安全规则

- 服务端权威校验坐标、地块资格、资源、队列容量、冷却、任务状态和所有权；不信任客户端时间或计算结果。
- 密码不得以明文、可逆加密或日志字段保存。使用适合密码的 KDF、独立 salt 和常量时间校验。
- 日志和错误响应不得泄露密码、token、cookie、数据库凭据或完整连接串。
- Protobuf 已发布字段号不得复用或改变语义；删除字段时保留为 `reserved`。所有请求、响应和事件携带协议版本与关联 ID。
- 明确区分可重试、冲突、未认证、无权限、校验失败和内部错误；不要将内部 Erlang term 直接暴露给客户端。

## 开发流程

1. 修改前使用 `rg` 查找公开 API、supervisor、schema、migration、协议和已有测试。
2. 按最小纵向切片实现：协议、领域命令、状态所有者、持久化、投影/推送和测试一起交付。
3. 业务功能使用 `$slg-feature-development`；多节点、故障恢复或一致性验证使用 `$slg-distributed-verification`。
4. 用户要求“按计划继续下一阶段”并包含开发、Review、修复和本地提交的完整交付时，使用 `$slg-deliver-next-stage` 编排全过程。
5. migration 只前向演进。不要重写已发布 migration；需要修正时新增 migration。
6. 保持变更聚焦，不顺手格式化或重构无关代码，不覆盖用户已有改动。

## 中文注释规范

- 关键业务与基础设施代码必须使用中文注释说明设计意图；Erlang/OTP、MySQL、Redis、JWT、Protobuf 等专有名词保留原文。
- 注释重点解释“为什么”：状态 owner、监督与重启策略、事务和行锁边界、幂等/重放不变量、跨节点超时与重试、背压、失败分类、安全限制及协议兼容要求。不要逐行复述代码语法。
- 对公开 facade、非直观的纯函数和关键 callback，优先使用 `%% @doc` 或紧邻代码的 `%%` 注释；修改行为时必须同步更新已经失效的注释。
- 动态 supervisor、临时 worker、异步探测和连接交接必须注释其生命周期及泄漏防护；数据库 migration 应注释新增字段或约束承担的业务不变量。
- 自动生成文件（例如 `slg_protocol_v1_pb.erl`）禁止手工补注释；应在 schema、生成脚本或调用层记录设计说明。
- 注释变更同样必须通过 `rebar3 compile`；EUnit、Common Test、xref、Dialyzer 和 release 是按影响范围选择的稳定态/发布门禁候选，不是开发循环中的逐次全量清单。

## rebar3 质量门禁

根据变更范围运行下列命令；项目尚未提供相应配置时，先在实现中建立配置，不以其他构建工具替代：

```powershell
rebar3 compile
rebar3 eunit
rebar3 ct
rebar3 xref
rebar3 dialyzer
rebar3 as prod release -n slg_all_release
```

- EUnit 覆盖纯函数、资源公式、坐标映射、校验和状态转换。
- Common Test 覆盖 OTP application、MySQL/Redis、HTTP/WebSocket、Protobuf 和多节点行为。
- 分布式测试不得依赖长时间真实等待；注入 clock 或显式触发 deadline。
- 交付时报告实际运行的命令与结果。未运行的门禁必须说明原因，不得写成已通过。
- 开发与 Review 修复期间只运行 compile、受影响 EUnit/CT 和 `git diff --check`；不得在代码仍持续变化时反复运行完整门禁。
- 只有范围冻结、唯一复审结束、P0/P1 修复完成且聚焦测试通过后，才进入稳定态并执行一次完整阶段门禁。完整门禁失败后先退出稳定态并用最小复现修复，禁止在输入未变化时反复运行同一失败命令。

## 完成定义

- 行为、协议、migration、公开类型和测试保持一致。
- 新状态进程有 supervisor、明确 owner、恢复路径和终止语义。
- 新命令定义幂等键、事务边界、失败分类和重试行为。
- 新分布式路径覆盖重复投递、节点中断、旧 owner 与缓存失效场景。
- rebar3 相关门禁通过，或明确记录可复现的外部阻塞。

## Code Review Rules

- 标记任何绕过 MySQL 权威状态、绕过 Partition lease epoch 或依赖 Redis/ETS 保证持久性的改动。
- 标记任何每玩家/每资源秒级 tick、未持久化的长任务或不可恢复 timer。
- 标记未受监督的长生命周期进程、跨应用内部模块调用、阻塞 `gen_server` callback 和无上限 mailbox 风险。
- 标记缺少幂等、fencing、事务/outbox 或协议兼容策略的跨节点写入。
- 格式问题交给自动化工具；评审优先关注正确性、所有权、恢复与可观测性。
