# SLG 本地网页测试客户端

这是开发联调工具，不会被 `rebar3` release 打包，也不会保存账号密码、access token 或 refresh token 到 localStorage、Cookie 和日志。令牌仅存在于当前浏览器页面内存中。

## 启动

1. 按项目根目录的本地运行说明启动 MySQL、Redis 与 SLG Gateway，确认 `http://127.0.0.1:8080/health/ready` 返回成功。
2. 在本目录安装依赖并启动开发服务器：

   ```powershell
   npm install
   npm run dev
   ```

3. 在浏览器打开 `http://127.0.0.1:5173`，注册账号后登录。页面会自动向 Gateway 发起 WebSocket 认证并拉取玩家快照。

Vite 将 `/v1`、`/health` 和 WebSocket 请求反向代理到 `127.0.0.1:8080`，因此不需要修改服务端 CORS 配置。端口 `5173` 已被占用时会直接失败，避免误连其他本地服务。

## 可验证链路

- HTTP：账号注册、登录、refresh、logout、Gateway health；所有变更命令携带随机 `command_id` 和 `X-Correlation-ID`。
- WebSocket 二进制 Protobuf：认证、玩家快照、城内建筑升级、地图视野、世界建筑、行军。
- 部队列表显示 MySQL 权威坐标；选择部队或行军完成后，会把当前位置自动填入下一次行军起点。
- 世界建筑类型使用下拉框；当前 MVP 合法类型为“要塞（fort）”，不会再提交服务端不支持的 `outpost`。
- 状态查询：世界建筑、行军和其关联任务创建后每 2 秒查询一次，最多 120 次。任务进入 `succeeded`、聚合进入 `completed` 等终态后立即停止；服务端返回可重试错误时自动退避，页面进入后台、连接中断或退出时立即取消轮询。

`npm run dev` 与 `npm run build` 会先从 `apps/slg_protocol/priv/proto/slg_protocol_v1.proto` 同步协议文件。修改服务端协议后无需手工复制客户端 schema。

## 验证构建

```powershell
npm test
npm run build
```

Stage 13 的无头容量/稳定性工具复用本目录的 `protobufjs`，但不启动浏览器。正式 30 分钟、显式
短时 smoke、隔离数据 seed/cleanup 和 JSON 报告说明见
[`ops/stage13/README.md`](../../ops/stage13/README.md)。脚本静态检查入口为 `npm run soak:check`。

生产预览仍需把 Gateway 运行在 `127.0.0.1:8080`：

```powershell
npm run preview
```
