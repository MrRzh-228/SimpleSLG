# ADR-0001：OTP Application 边界

- 状态：已接受
- 日期：2026-08-09

## 上下文

服务端需要同时支持 HTTP/WebSocket 接入、在线玩家状态、世界地图分区、持久化任务和 MySQL/Redis 访问。若全部代码位于单一 application，领域状态 owner、故障恢复和独立节点部署边界将难以识别。

## 决定

采用 rebar3 umbrella，并划分八个 OTP applications：

- `slg_core`：稳定 ID、时间、错误、命令/事件信封及节点运行基础。
- `slg_protocol`：HTTP/Protobuf 契约与兼容。
- `slg_gateway`：连接、鉴权、限流、会话和路由。
- `slg_account`：账号、凭证、角色创建和登录流程。
- `slg_player`：在线玩家、城市、资源、城内建筑与部队入口。
- `slg_world`：地图分区、地块、世界建筑与行军。
- `slg_scheduler`：持久化 deadline task 的发现、投递和恢复。
- `slg_store`：MySQL/Redis adapter、事务、migration 与 outbox。

跨 application 调用只能依赖对方稳定的 `*_api` facade。PID、内部 `gen_server` 消息及 ETS 表均不构成公共接口。

允许依赖方向为接入层到领域 facade，再到 `slg_store` 和 `slg_core`。禁止领域 application 相互引用内部模块，也禁止循环依赖。

## 影响

- 每个 application 拥有独立根 supervisor。
- 玩家会话和地图分区分别由动态 supervisor 托管。
- 可从同一代码库生成 gateway、logic、world、scheduler 和全量开发 release。
- 初期文件数量增加，但故障域、部署职责和数据 owner 更明确。

## 被否决方案

- 单体 application：不能清晰表达节点职责和状态所有权。
- 每个微服务独立仓库：MVP 阶段会增加协议同步、依赖发布和本地开发成本。
