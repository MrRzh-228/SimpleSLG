# 功能纵向切片检查表

## 契约

- 定义请求、成功响应、推送事件和稳定错误码；明确 `command_id`、`correlation_id` 和协议版本。
- HTTP 选择正确状态码；WebSocket Protobuf 保持已发布字段号，不复用删除字段。
- 对坐标、ID、字符串、列表、分页和 payload 大小设置服务端边界。

## 领域与 OTP

- 将规则写为可独立测试的纯函数；callback 负责串行化和副作用编排，不堆积计算与 SQL。
- 明确状态 owner、公开 facade、同步/异步语义、超时、mailbox/backpressure 和 supervisor 策略。
- callback 中不执行无上限阻塞 I/O；需要异步工作时使用受监督 worker，并用稳定 ID 回传结果。

## 持久化

- 新增前向 migration、唯一键、外键/约束和支持查询路径的索引；不要依赖应用校验替代数据库关键约束。
- 明确 MySQL transaction、outbox、Redis key 生命周期、ETS 重建方式和缓存失效顺序。
- 为命令和 task 设置唯一幂等约束；重试必须复用原 ID。

## 测试

- EUnit：校验、公式、状态转换、边界和重复输入。
- Common Test：application 启动、真实 adapter、migration、网络契约、持久任务和恢复。
- 分布式影响：调用 `$slg-distributed-verification` 覆盖 owner 接管、重复投递和节点中断。

## rebar3 门禁

按变更范围执行：

```powershell
rebar3 compile
rebar3 eunit
rebar3 ct
rebar3 xref
rebar3 dialyzer
rebar3 as prod release
```

不要声称未执行的命令已通过。外部 MySQL/Redis 不可用时，报告准确配置和失败位置。
