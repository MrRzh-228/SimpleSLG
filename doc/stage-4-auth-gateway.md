# 第四阶段：认证与 Gateway

本阶段实现计划书第 4 周交付：Cowboy HTTP/WebSocket、版本化 Protobuf envelope、
JWT/bcrypt、可轮换的刷新令牌、幂等注销，以及基础健康和指标端点。

## HTTP 接口

Gateway 直接启动时默认仅监听 `127.0.0.1:8080`；Compose 中显式设置
`SLG_HTTP_BIND=0.0.0.0`，再由宿主机的 `127.0.0.1:8080` 端口映射控制暴露范围：

- `GET /health/live`
- `GET /health/ready`
- `GET /metrics`
- `POST /v1/accounts/register`
- `POST /v1/sessions`
- `POST /v1/sessions/refresh`
- `DELETE /v1/sessions/current`
- `GET /v1/game/ws`（WebSocket Upgrade）

早期路径 `/health`、`/v1/account/register`、`/v1/account/login` 和
`/v1/account/refresh` 作为兼容别名保留。新客户端只使用上面的 canonical 路径。
`/health/ready` 只有在至少一个通过 `pg` 发现的账号服务及其 bcrypt、MySQL、Redis
依赖全部就绪时返回 200，否则返回 503；`/metrics` 只暴露当前节点注册的 Prometheus 指标。

HTTP 请求体为 `application/json`，最大 16 KiB。客户端可以通过
`X-Correlation-ID` 传递不超过 64 字节的关联 ID；服务端会在响应头和响应体中回传，
未提供时由 Gateway 生成。注册事件会将该 ID 写入 Outbox 元数据，以便跨服务追踪。
所有响应携带 `schema_version=1`。注册、登录、刷新和注销请求都必须携带 8～64 字节的
`command_id`，以保证重试幂等。账号只接受 3～32 位小写字母、数字和下划线；服务端会
将输入统一转换为小写。密码为 8～128 字节。

注册示例：

```json
{
  "command_id": "register-20260810-0001",
  "account_name": "player_01",
  "password": "replace-with-a-strong-password"
}
```

第 5 周起，注册成功响应会追加 `registration_id`、`registration_status` 和角色摘要；
初始化暂时不可用时返回 HTTP 202 与 `pending`，客户端使用相同 `command_id` 重试或查询
`GET /v1/registrations/{id}`。完整恢复语义见 `stage-5-registration-player.md`。

登录同样使用稳定 `command_id`。Refresh Token、命令结果与 `account.session.created`
Outbox 事件在同一事务提交；响应丢失后可跨 logic 节点重放并重建完全相同的令牌：

```json
{
  "command_id": "login-20260810-0001",
  "account_name": "player_01",
  "password": "replace-with-a-strong-password"
}
```

Access Token 是 15 分钟有效的 HS256 JWT。Refresh Token 是一次性不透明令牌，服务端
只保存其 SHA-256 摘要；刷新成功后旧令牌立即撤销。同一 `command_id` 的刷新重试会返回
完全相同的 Access Token 和替代 Refresh Token，因此可以安全跨 logic 节点重放；不得用新的
`command_id` 重试已经提交的刷新。账号被停用后，首次刷新和已处理命令的重放都会被拒绝。
刷新示例：

```json
{
  "command_id": "refresh-20260810-0001",
  "refresh_token": "opaque-refresh-token"
}
```

注销请求使用当前 Refresh Token；撤销、命令结果与 `account.session.revoked` Outbox 事件
在同一 MySQL 事务内提交。同一 `command_id` 可安全重放且不会产生第二个撤销事件：

```json
{
  "command_id": "logout-20260810-0001",
  "refresh_token": "opaque-refresh-token"
}
```

生产环境必须通过
`SLG_JWT_SECRET` 提供至少 32 字节的随机密钥。

bcrypt NIF 作为可选运行依赖加载：Linux 发布包显式包含并启动 bcrypt；Windows 本地环境
不加载当前不兼容的 NIF，账号应用仍可启动，但密码服务健康状态为不可用且认证操作失败关闭。
包含 bcrypt 的认证集成测试应在 Linux 容器内运行。

## WebSocket 协议

WebSocket 只接受最大 64 KiB 的二进制 Protobuf 帧。连接后 5 秒内必须发送
`ws.auth.request.v1`，Access Token 放在 `WsAuthRequest` payload 内，禁止放入 URL。
认证成功后服务端返回 `ws.auth.response.v1`；当前阶段还支持
`ping.request.v1` / `pong.response.v1`。

协议源文件为 `apps/slg_protocol/priv/proto/slg_protocol_v1.proto`。修改协议后执行：

```powershell
rebar3 compile
escript tools/generate_protocol.escript
rebar3 compile
```

生成的 `slg_protocol_v1_pb.erl` 提交到仓库，禁止手工编辑。已发布字段号不得复用。

## 数据迁移与验收

本阶段使用前向迁移 `003`～`006`，包括账号、刷新令牌、命令请求摘要及 Outbox 关联 ID；
注销复用这些约束，不新增 migration。
迁移仍由明确的
运维步骤执行，业务节点不会并发自动迁移。

真实 MySQL/Redis、bcrypt、HTTP 和二进制 WebSocket 回调验收：

```powershell
docker compose run --rm --no-deps --entrypoint rebar3 `
  -e SLG_REAL_DB_TESTS=true -e SLG_BCRYPT_LOG_ROUNDS=4 `
  logic-a ct --sys_config config/sys.config `
  --suite apps/slg_account/test/slg_account_real_SUITE --verbose
```
