---
name: slg-distributed-verification
description: 设计并执行 Erlang/OTP 29 MMO-SLG 的多节点 Common Test、状态一致性、地图 Partition 接管、lease epoch fencing、任务幂等、缓存失效、进程重启和断线恢复验证。用于验证分布式功能、复现并发或恢复缺陷、建立故障注入与发布门禁；纯函数或单模块测试应直接使用项目常规 EUnit 流程。
---

# SLG 分布式验证

## 工作流

1. 读取根 `AGENTS.md`，使用 `rg` 找到被测 supervisor、facade、owner、schema、task、clock 和现有测试。
2. 阅读 [distributed-test-matrix.md](references/distributed-test-matrix.md) 选择最小但足够的测试层级。
3. 涉及故障或恢复时阅读 [failure-recovery-scenarios.md](references/failure-recovery-scenarios.md)，明确故障注入点和必须保持的不变量。
4. 在测试前记录初始节点拓扑、Partition epoch、权威数据库状态和命令/任务 ID。同时一次性预检 Docker daemon、Compose 依赖、隔离 schema 权限、具名节点和 cookie；写入阶段账本后不重复探测未变化环境。
5. 使用 Common Test 生命周期启动和清理受控节点与依赖；注入 clock 或显式触发 deadline，禁止真实长等待。
6. 同时验证客户端结果、MySQL 权威状态、owner/epoch、outbox/task 和重复副作用，而不是只检查返回值。
7. 用 rebar3 运行测试，保留失败 suite/case、seed、日志目录和复现命令。

## 执行成本控制

- 从测试矩阵选择能证明不变量的最低层级：纯逻辑用 EUnit，数据库特有语义才进入真实 adapter CT，多节点行为才启动 peer/release。
- migration 的约束表达式、规范化和组合边界用纯函数测试覆盖；开发阶段从上一已验证版本的只读基线 schema 克隆隔离库，只应用本阶段新增 migration，并为每类 MySQL 特有行为保留一个代表性成功/失败 case。空库 001～最新链只在第 13～14 周候选/发布门禁执行。
- 一个交付阶段只启动一次 Compose 依赖栈并克隆一个隔离 schema/namespace，所有聚焦 case 复用它，最后统一清理。记录基线版本、新增 migration 范围和 checksum；禁止在每个 case 前后重启容器、创建新数据库或回退到开发者数据库。
- 修复循环只运行指定 suite/case；范围冻结、唯一复审结束且 P0/P1 修复完成后，相关 suite 才完整运行一次。相同代码、配置和依赖下已经通过的命令直接复用结果。
- 存储 migration case 不应隐式启动完整 world bootstrap、生成全量地图、重新执行既有 migration 或启动其他无关 application；用最小 application 集合和 fixture 证明新增 migration 不变量。
- 单条聚焦门禁超出预期时间时先定位环境启动、重复 migration、数据量和真实等待，禁止不分析原因地反复运行同一命令。
- 真实依赖 suite 启动前一次性完成服务状态、schema/GRANT、测试时区和 peer cookie 预检；suite 内不得再为每个 case 创建数据库、启动容器或修补节点连接。
- 为每条聚焦命令设置上限；60 秒无输出先报告，达到预算即终止并读取最小日志。只有测试代码、生产代码、配置或外部状态变化后才重跑失败 case。
- 修复最终 SQL、migration 或共享测试夹具后，稳定态必须在最终输入和同一基线版本上完整运行相关 suite 一次；此前旧输入通过项只用于定位，不能拼成最终通过声明。完整 suite 仍只应用本阶段新增 migration。

## 验证原则

- 优先验证不变量：最多一个 owner、最多一次领域效果、资源守恒、状态可恢复、旧 epoch 不可写。
- 故障注入必须可逆并局限于测试环境。不要操作共享或生产 MySQL/Redis。
- 每个测试生成唯一 world/account/partition/key namespace，并在 suite teardown 清理。
- 不用 `timer:sleep/1` 猜测最终一致性。使用可观察条件和有上限的轮询 helper。
- 锁等待和接管测试必须有确定性屏障，证明请求已经到达目标 DML/状态后再推进 clock、过期 lease 或释放锁；禁止用固定 sleep 猜测执行位置。
- 不因 Redis/节点中断接受权威数据丢失；允许的降级必须在断言中明确。

## 输出要求

- 报告覆盖的拓扑、故障点、不变量、rebar3 命令和结果。
- 失败时给出最小复现、权威状态差异和相关日志路径；不要只粘贴最终异常。
- 无法运行真实依赖时，明确区分已通过的模拟测试与未验证的真实集成路径。
