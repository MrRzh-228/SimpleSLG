---
name: slg-otp-architecture
description: 设计和评审 Erlang/OTP 29 MMO-SLG 的应用边界、supervision tree、玩家进程、地图分区、节点归属、存储权威、跨区消息及一致性策略。用于新增服务或 OTP application、调整数据所有权、设计分布式流程、地图扩缩容与故障接管、撰写或评审架构决策；普通局部功能实现应使用 slg-feature-development。
---

# SLG OTP 架构设计

## 工作流

1. 读取根 `AGENTS.md`，确认当前目标、MVP 边界和质量门禁。
2. 使用 `rg` 检查现有 OTP applications、公开 facade、supervisor、注册表、schema、migration、协议与测试。不要从目标架构反推仓库现状。
3. 阅读 [architecture-baseline.md](references/architecture-baseline.md)，确定职责、依赖方向和进程所有权。
4. 涉及状态、一致性、地图、调度或故障接管时，同时阅读 [consistency-and-partitioning.md](references/consistency-and-partitioning.md)。
5. 先定义状态 owner、命令入口、事务边界和失败语义，再选择 process、table、cache 或消息机制。
6. 检查正常路径、重复请求、进程重启、节点中断、租约过期、Redis 不可用和 MySQL 暂时失败。
7. 输出决策、替代方案、影响的公开接口、数据迁移、测试与回滚/兼容策略。需要实现时保持最小安全变更。

## 不可破坏约束

- 保持 MySQL 权威、Redis 可丢失、ETS 可重建。
- 保持每玩家命令串行化、每 Partition 单写者和 epoch fencing。
- 保持逻辑 Partition ID 稳定；扩缩容只能改变 owner。
- 保持持久 deadline task 和惰性资源结算，不引入每玩家全局 tick。
- 保持应用公开 facade；禁止依赖远端 PID、内部消息形状或跨应用内部模块。
- 不因“分布式 Erlang 位置透明”省略路由、超时、幂等、背压和故障语义。

## 输出要求

- 对设计任务给出：上下文、决定、数据流、状态 owner、接口、失败模式、测试和兼容策略。
- 对评审任务先列可导致数据错误、双写、丢任务或不可恢复的发现，再列改进建议。
- 若改变既定应用边界、Partition 映射或数据权威层，明确要求 ADR 与迁移计划。
