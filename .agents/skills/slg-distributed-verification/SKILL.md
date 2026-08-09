---
name: slg-distributed-verification
description: 设计并执行 Erlang/OTP 29 MMO-SLG 的多节点 Common Test、状态一致性、地图 Partition 接管、lease epoch fencing、任务幂等、缓存失效、进程重启和断线恢复验证。用于验证分布式功能、复现并发或恢复缺陷、建立故障注入与发布门禁；纯函数或单模块测试应直接使用项目常规 EUnit 流程。
---

# SLG 分布式验证

## 工作流

1. 读取根 `AGENTS.md`，使用 `rg` 找到被测 supervisor、facade、owner、schema、task、clock 和现有测试。
2. 阅读 [distributed-test-matrix.md](references/distributed-test-matrix.md) 选择最小但足够的测试层级。
3. 涉及故障或恢复时阅读 [failure-recovery-scenarios.md](references/failure-recovery-scenarios.md)，明确故障注入点和必须保持的不变量。
4. 在测试前记录初始节点拓扑、Partition epoch、权威数据库状态和命令/任务 ID。
5. 使用 Common Test 生命周期启动和清理受控节点与依赖；注入 clock 或显式触发 deadline，禁止真实长等待。
6. 同时验证客户端结果、MySQL 权威状态、owner/epoch、outbox/task 和重复副作用，而不是只检查返回值。
7. 用 rebar3 运行测试，保留失败 suite/case、seed、日志目录和复现命令。

## 验证原则

- 优先验证不变量：最多一个 owner、最多一次领域效果、资源守恒、状态可恢复、旧 epoch 不可写。
- 故障注入必须可逆并局限于测试环境。不要操作共享或生产 MySQL/Redis。
- 每个测试生成唯一 world/account/partition/key namespace，并在 suite teardown 清理。
- 不用 `timer:sleep/1` 猜测最终一致性。使用可观察条件和有上限的轮询 helper。
- 不因 Redis/节点中断接受权威数据丢失；允许的降级必须在断言中明确。

## 输出要求

- 报告覆盖的拓扑、故障点、不变量、rebar3 命令和结果。
- 失败时给出最小复现、权威状态差异和相关日志路径；不要只粘贴最终异常。
- 无法运行真实依赖时，明确区分已通过的模拟测试与未验证的真实集成路径。
