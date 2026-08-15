# 网页测试客户端计划书与操作说明

## 目标与边界

本客户端只用于本地开发和人工验收，不进入服务端 release，也不替代 EUnit/Common Test。
它覆盖注册、登录、WebSocket 鉴权、角色快照、城内建筑升级、地图查看、世界要塞建造、
行军和异步状态轮询。战斗、联盟、赛季、管理后台以及生产级美术不在范围内。

首版选择“命令响应 + 状态查询”而不是在线事件 relay。原因是当前 outbox 尚未定义面向连接的
durable ACK、游标和断线补发；测试客户端可以通过有界轮询观察 MySQL 权威状态，同时保留以后
接入 `TileChanged`、`TaskChanged`、`MarchChanged` 的协议兼容空间。

## 技术方案

- 形态：单页 TypeScript 应用，使用原生 DOM 和 CSS，不引入 React/Vue。
- 开发服务器：仅为客户端提供静态资源，并把 HTTP `/v1` 与 WebSocket `/v1/game/ws`
  反向代理到 `127.0.0.1:8080`，因此服务端无需为测试工具放宽 CORS。
- 协议：HTTP 使用 JSON；认证后的 WebSocket 只发送二进制 Protobuf `Envelope`。
- Protobuf：从 `apps/slg_protocol/priv/proto/slg_protocol_v1.proto` 生成浏览器 codec。
  实现阶段必须锁定并审查生成工具版本，提交 lockfile；禁止手工维护第二份字段号。
- Secret：access/refresh token 只保存在页面内存，不写 localStorage、不输出到日志面板。
- ID：每次操作生成 8～64 字符的稳定 `command_id` 和独立 `correlation_id`；用户点击“重试”
  时复用原 `command_id`，点击“新操作”才生成新 ID。

建议目录（实现客户端时创建）：

```text
tools/web-test-client/
  index.html
  src/app.ts
  src/http.ts
  src/ws.ts
  src/protocol.ts
  src/state.ts
  src/style.css
  generated/slg_protocol_v1.ts
  package.json
  package-lock.json
```

该目录是开发工具，不成为 Erlang 服务端的依赖或正式构建入口；服务端仍只由 rebar3 构建。

## 页面布局

1. 连接区：Gateway 地址、live/ready 状态、WebSocket 状态和最后一次错误。
2. 账号区：注册、登录、刷新、注销；密码输入框永不回显到日志。
3. 玩家区：角色、城市、四资源、城内建筑与部队快照；可选择建筑并发起升级。
4. 地图区：输入中心坐标和半径，以网格颜色展示 terrain、passable 和 move cost。
5. 世界操作区：选择己方部队、目标坐标，发起要塞建造或行军。
6. 状态跟踪区：按 building/task/march ID 查询，展示状态、deadline、attempts 和版本。
7. 协议日志区：只记录时间、方向、message_type、correlation_id、command_id、状态码和
   脱敏 payload；token、密码和内部数据库错误必须过滤。

## 客户端操作流

### 注册和登录

1. 调用 `POST /v1/accounts/register`，保存返回的 registration/player 摘要。
2. 调用 `POST /v1/sessions` 获取 token。
3. 连接 `GET /v1/game/ws`，5 秒内发送 `ws.auth.request.v1`。
4. 收到 `ws.auth.response.v1` 后请求 `player.snapshot.request.v1`。

### 城内建筑

1. 从玩家快照选择 building ID。
2. 发送 `city.building.upgrade.request.v1`。
3. 响应中的 building 包含 `finish_at/task_id`；客户端每 2 秒重新请求玩家快照。
4. building 变为 `idle` 且 level 增加后停止轮询；最多轮询 120 次。

### 世界建筑

1. 查看出生区域地图，从建筑类型下拉框选择当前 MVP 支持的 `fort`，选择合法目标并发送 `world.build.start.request.v1`。
2. 保存响应中的 `building_id` 和 `task_id`。
3. 每 2 秒交替发送 `world.build.status.request.v1` 与
   `world.task.status.request.v1`；building=`completed` 或 task=`failed` 时停止。
4. 查询返回 forbidden/not-found 时停止，不自动改用其他玩家或数据库查询。

### 行军

1. 从玩家快照选择 idle troop，使用服务端快照/上次行军结果中的位置作为起点。
2. 发送 `world.march.start.request.v1`，保存 `march_id/arrival_task_id` 和服务端路径。
3. 浏览器根据 `started_at/arrive_at` 插值展示，不向服务端发送逐格移动。
4. 每 2 秒查询 march 与 task；march=`completed` 或 task=`failed` 时停止，最多 120 次。完成后重新读取玩家快照，确保在线会话中的部队坐标与 MySQL 权威位置一致。

轮询只用于本地测试且必须有单实体、固定间隔和次数上限；页面隐藏、WebSocket 断开或用户注销时
立即取消全部轮询，避免制造无上限请求。

## 本地操作说明

客户端实现完成后的推荐启动顺序：

```powershell
docker compose up --build -d
docker compose ps
```

确认以下端点正常：

```powershell
Invoke-RestMethod http://127.0.0.1:8080/health/live
Invoke-RestMethod http://127.0.0.1:8080/health/ready
```

随后在 `tools/web-test-client` 安装已锁定依赖并启动开发服务器，浏览器访问其输出的本地地址。
客户端开发服务器必须把 `/v1` 和 WebSocket upgrade 代理到 `http://127.0.0.1:8080`。

建议人工冒烟顺序：注册 → 登录 → WS 鉴权 → 玩家快照 → 城建升级 → 地图查看 →
世界要塞建造及状态查询 → 行军及状态查询 → 刷新页面后重新登录并查询原 ID。

## 验收标准

- Chrome/Edge 当前稳定版可完成上述人工冒烟，不需要直接访问 MySQL/Redis。
- 所有请求与响应能按 correlation/command ID 配对；断线不会把旧响应绑定到新操作。
- 世界建筑和行军最终状态可通过查询观察，失败显示稳定错误码与 retryable 标记。
- 日志中不存在密码、token、Cookie、数据库凭据或完整连接串。
- codec 可从仓库 `.proto` 确定性重建，字段号与 Erlang 生成物一致。

## 当前交付状态

网页测试客户端已按本计划实现，支持注册、登录、快照、城建升级、地图、世界要塞、行军和状态轮询；部队起点由快照中的权威坐标自动填入。

服务端已经提供设计所需的三个查询：

- `world.build.status.request.v1` / `world.build.status.response.v1`
- `world.task.status.request.v1` / `world.task.status.response.v1`
- `world.march.status.request.v1` / `world.march.status.response.v1`

task 查询只接受认证玩家自己的 `world_building` 或 `march` 聚合；城内建筑进度继续使用玩家快照。
