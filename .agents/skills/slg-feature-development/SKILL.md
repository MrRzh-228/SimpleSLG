---
name: slg-feature-development
description: 按纵向切片实现 Erlang/OTP 29 SLG 业务功能，覆盖 HTTP/WebSocket Protobuf 契约、公开 OTP API、玩家或地图状态进程、MySQL 事务与 migration、Redis/ETS 投影、幂等、错误分类及 rebar3 测试。用于账号角色注册登录、部队行军、城内/世界建筑、木石铁粮产出及后续玩法开发；架构重划应先使用 slg-otp-architecture。
---

# SLG 功能开发

## 工作流

1. 读取根 `AGENTS.md` 并用 `rg` 找到相邻纵向切片、公开 API、schema、migration、协议和测试。
2. 阅读 [feature-delivery-checklist.md](references/feature-delivery-checklist.md)。涉及 MVP 玩法时再阅读 [mvp-use-cases.md](references/mvp-use-cases.md) 的相关章节。
3. 先写成功条件、服务端校验、状态 owner、幂等键、事务边界、错误和恢复行为。
4. 以兼容方式更新 HTTP/Protobuf 契约，然后实现领域纯函数、OTP facade/owner、持久化与投影。
5. 先增加最小 EUnit，再增加跨 application、存储、网络或任务路径的 Common Test。
6. 开发期间只执行 compile 与受影响测试；交付工作流确认范围冻结和 Review 修复完成后，再执行一次与风险相称的完整阶段门禁，并检查 diff 中是否混入无关改动。
7. 报告行为变化、migration/协议、幂等与失败语义、测试命令和结果。

## 决策边界

- 若功能要求改变 application 依赖、Partition 映射、owner 模型、MySQL 权威或 task 语义，暂停局部实现并使用 `$slg-otp-architecture` 形成决策。
- 若需求未规定数值平衡，使用配置/数据表表达，不在代码中发明生产数值。
- 不为未来战斗、联盟或赛季提前增加未被当前切片使用的抽象。
- 不通过直接写 ETS/Redis、伪造 callback message 或跨应用内部调用绕过领域公开 API。

## 交付标准

- 一个功能切片必须能够从客户端命令追踪到权威提交和响应/推送。
- 重复 `command_id`、断线重试和 task 重投不得产生重复扣费、对象或奖励。
- 新增 deadline 行为必须可在测试中注入 clock 或显式触发，不依赖真实等待。
