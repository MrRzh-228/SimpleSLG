# 网页游戏客户端计划书（SLG_WEB/）

本文档是面向玩家的正式网页 SLG 游戏前端的完整设计计划书，覆盖总体架构、UI 设计与具体实现方案。
它以当前服务端（第 1～12 阶段 MVP）已交付的能力为契约基础；`tools/web-test-client` 继续保留为
协议调试工具，不因本客户端的引入而改动。

## 1. 目标与边界

### 1.1 目标

- 提供一个可运行在 Chrome/Edge 当前稳定版的网页游戏客户端，完整覆盖 MVP 全部玩法入口：
  **注册、登录、WebSocket 鉴权、玩家快照（资源/建筑/部队）、城内建筑升级、世界地图浏览、
  世界要塞建造、部队行军与状态跟踪**。
- 以"命令-响应 + 状态轮询"为同步模型；服务端推送事件（`march.changed.v1` 等）仅做协议兼容预留，
  不作为功能依赖。
- UI 采用深色战争风格，地图为全屏主视觉，HUD 面板悬浮，达到"像个游戏"而非"调试表单"的体验。

### 1.2 非目标（与服务端 MVP 边界一致）

- 战斗、联盟、聊天、赛季、跨服、付费不在范围内；但架构上预留扩展点：
  - 路由层预留多页面/多弹窗结构；
  - 状态层按领域切片（auth/game/world），新玩法新增切片即可；
  - 地图渲染器按图层组织（地形/世界建筑/部队/行军），新实体新增图层，不重写渲染循环。
- 不做移动端原生壳、PWA 离线与生产级美术资源；首版用 Canvas 程序化绘制 + 开源图标字体。
- 开发期通过 Vite 反向代理与网关同源通信，服务端零 CORS 放开；地图要塞占用通过已发布兼容扩展的
  `map.view` 返回，不依赖前端猜测。

## 2. 服务端现状：玩法与接口契约总结

以下内容从服务端源码提炼，是本前端唯一信任的契约来源。数值如无说明均来自
`apps/slg_core/priv/game.v1.json`（schema_version=1）与 `apps/slg_protocol/priv/proto/slg_protocol_v1.proto`。

### 2.1 主要玩法规则速查

| 玩法域 | 规则 |
|---|---|
| 资源 | 木/石/铁/粮四种；初始各 1000，容量各 10000，产出各 1/秒；按 `last_settled_at` 惰性结算，任何快照读取触发结算 |
| 城内建筑 | 5 个槽位：伐木场/采石场/铁矿场/农田（产资源）+ 仓库（+容量）；升级一律 60 秒；单城同时仅 1 个升级队列 |
| 升级消耗 | 伐木场=木 100；采石场=石 100；铁矿场=铁 100；农田=粮 100；仓库=木 50+石 50；每级产速 +1/秒或容量 +1000，上限 20 级 |
| 世界地图 | 256×256 格，64 个 32×32 逻辑分区；地形：平原 70%（cost 1）、森林 20%（cost 2）、山 7%、水 3%（不可通行） |
| 视野查询 | `map.view` 中心 + 半径，半径上限 **16**；响应含 min/max、静态 tile 列表和 `buildings` 要塞快照（building_id/player_id/x/y/type/state/finish_at） |
| 世界要塞 | 仅 `fort` 一种；限主城 3×3 领地内（|dx|≤1 且 |dy|≤1）、非城格、可通行格；120 秒；耗木 200+石 200；每玩家同时仅 1 个在建；同格全服唯一 |
| 行军 | 四方向 A*（节点上限 4096、路径上限 512）；时长 = ceil(总 cost / 速度)，速度 1 cost/秒（森林格耗时 ×2）；同一部队行军中不可再派 |
| 行军状态机 | `marching` →（到达，部队坐标已更新）→ `awaiting_source_confirm` → `completed`（部队回 idle）；完成后 march 记录可继续查询 |
| 部队 | 注册时创建 1 支：100 单位、初始位置=城坐标；无兵种/训练玩法 |
| 出生点 | 出生网格从 (2,2) 起步长 4；超容量注册报 `world_full` |
| 任务 | 建筑/要塞/行军完成均由持久 deadline task 驱动；客户端只能通过查询观察状态（pending/running/succeeded/failed + attempts） |

### 2.2 HTTP 接口（JSON，Gateway 默认 `127.0.0.1:8080`）

统一约定：

- 请求头 `Content-Type: application/json`（否则 415），body 上限 16 KiB（413）。
- 可选 `X-Correlation-ID`（1–64 字节，`[A-Za-z0-9._:-]`），响应头 `x-correlation-id` 回显。
- 响应信封：成功 `{"schema_version":1,"correlation_id":"...","ok":true,"data":{...}}`；
  失败 `{"ok":false,"error":{"code":"...","retryable":bool}}`。
- **所有写请求必须携带 `command_id`**（8–64 字节，`[A-Za-z0-9._:-]`）；同一 command_id 重试幂等，
  换内容重放报 409 `command_id_reused`。
- 状态码映射：validation→400、unauthenticated→401、forbidden→403、conflict→409、retryable→503、其余→500。

| 方法与路径 | 用途 | 请求体（data 外字段） | 成功响应要点 |
|---|---|---|---|
| POST `/v1/accounts/register` | 注册 | `command_id`、`account_name`（3–32 字节，小写 `^[a-z0-9_]+$`）、`password`（8–128 字节） | Saga 完成返回 201：`account_id`、`registration_id`、`registration_status`、`player` 摘要；未完成返回 202（pending） |
| GET `/v1/registrations/{id}` | 注册 Saga 恢复/查询（无副作用、可轮询，不需密码） | — | `status`：`account_created`/`birth_reserved`/`completed`/`failed`；completed 附 `player`（player_id、city_x/y 等） |
| POST `/v1/sessions` | 登录 | `command_id`、`account_name`、`password` | `access_token`（JWT，TTL 900 秒）、`refresh_token`（TTL 30 天）、`expires_at`、`player` 摘要 |
| POST `/v1/sessions/refresh` | 令牌轮换 | `command_id`、`refresh_token` | 新 `access_token` + 新 `refresh_token`（旧 refresh 即失效） |
| DELETE `/v1/sessions/current` | 注销 | `command_id`、`refresh_token` | `logged_out:true` |
| GET `/health/live`、`/health/ready` | 健康检查（登录页服务状态指示） | — | live 恒 200；ready 依赖账号/存储/世界节点，503 表示未就绪 |

注册与登录的关键错误：409 `account_exists`、401 `invalid_credentials`（账号不存在与密码错误不可区分）、
409 `world_full`（Saga failed 的 `last_error_code`）、400 `invalid_account_name`/`invalid_password`、
503 `auth_busy`/`storage_unavailable` 等（retryable=true，可退避重试，重试复用原 command_id）。

### 2.3 WebSocket 协议（`GET /v1/game/ws`）

连接与帧：

- 仅接受二进制帧（文本帧 close 1003）；一帧 = 一条完整 Protobuf `Envelope`，无额外长度前缀，单帧上限 64 KiB。
- 连接建立后 **5 秒内**必须发送 `ws.auth.request.v1`（payload 携带 access_token）完成认证；
  认证失败先回 `ws.auth.response.v1`（authenticated=false + error_code）再 close 1008。
- **空闲 60 秒服务端主动断开** → 客户端必须周期发送 `ping.request.v1` 心跳保活。
- 领域错误不关连接，回 `error.response.v1`（`ErrorResponse{error_code, retryable}`，携带原
  correlation_id/command_id）；协议违规 close 1008。
- 顶号：同账号新连接认证成功后，旧连接收到 `session.replaced.v1` 推送随后 close 1008。

`Envelope` 字段：`schema_version`（必须=1）、`message_type`（1–128 字节）、`correlation_id`（0–64）、
`command_id`（**全部 8 类游戏命令均要求 8–64 字节且限定字符集，查询类（snapshot/map.view/
各类 status）也不例外，仅 `ping` 与 `ws.auth` 豁免；漏传或非法直接 `invalid_command_id` 拒绝**）、`actor_id`（uint64，响应中为 player_id）、`payload`（≤64 KiB）、
`sent_at_ms`。响应回传请求的 correlation_id 与 command_id，前端按 command_id 配对请求/响应。

命令目录（认证后可发送）：

| message_type（请求 → 响应） | 用途 | 备注 |
|---|---|---|
| `ping.request.v1` → `pong.response.v1` | 心跳；响应含 `server_time_ms` | 用于时钟偏移校准 |
| `player.snapshot.request.v1` → `player.snapshot.response.v1` | 玩家快照（资源/建筑/部队） | 部队坐标为权威值 |
| `city.building.upgrade.request.v1` → `...response.v1` | 建筑升级 | 请求 `building_id`；响应含新建筑状态（finish_at/task_id）与资源 |
| `map.view.request.v1` → `...response.v1` | 地图视野 | 请求 world_id/center_x/center_y/radius(≤16)；响应含地形 tiles 与要塞 buildings 投影；异步经 world 分发 |
| `world.build.start.request.v1` → `...response.v1` | 建造要塞 | world_id/x/y/building_type="fort"；异步 |
| `world.build.status.request.v1` → `...response.v1` | 要塞状态查询 | `building_id`；仅可查自己的聚合 |
| `world.march.start.request.v1` → `...response.v1` | 发起行军 | troop_id/world_id/start_x/start_y/target_x/target_y；start 必须等于部队权威坐标；异步 |
| `world.march.status.request.v1` → `...response.v1` | 行军状态查询 | `march_id`；完成后记录保留 |
| `world.task.status.request.v1` → `...response.v1` | 任务状态查询 | `task_id`（8–64 字节）；仅可查自己的聚合 |
| `error.response.v1` | 服务端错误 | 请求级失败，按 command_id 关联拒绝 |

关键约束：同一 command_id 在途重复提交会得到可重试错误 `map_view_in_flight`；
`troop_origin_mismatch`（不可重试）表示客户端起点过期，应先刷新快照；
推送事件 `march.changed.v1`/`tile.changed.v1`/`task.changed.v1` 已冻结在 proto 中但**当前无 durable
relay/断线补发**，前端一律以轮询为准。

### 2.4 错误分类与前端应对策略

| 分类 | 代表错误码 | 前端行为 |
|---|---|---|
| 校验失败（不可重试） | `invalid_account_name`、`invalid_password`、`invalid_coordinate`、`invalid_view_radius` | 表单/操作即时提示，修正后重新提交（新 command_id） |
| 冲突（多数不可重试） | `account_exists`、`command_id_reused`、`world_full`、`tile_occupied` | 明确文案提示；`command_id_reused` 提示"操作已被处理"并引导刷新状态 |
| 冲突（可重试=状态型） | `city_build_queue_busy`、`building_already_upgrading`、`insufficient_resources`、`world_build_queue_busy` | 提示当前占用/缺口，不自动重试 |
| 状态过期（不可重试） | `troop_origin_mismatch` | 自动刷新玩家快照回填权威坐标，提示用户重选目标 |
| 路径类（不可重试） | `unreachable`、`path_too_complex`、`target_not_passable` | 地图上标记目标不可达，提示换目标 |
| 服务忙/不可用（可重试） | `world_service_busy`、`world_service_unavailable`、`world_store_unavailable`（视野查询存储故障）、`auth_busy`、`map_view_in_flight`、`storage_unavailable` | 指数退避自动重试（复用原 command_id），超过上限转为 toast 提示 |
| 未认证 | `invalid_access_token`、`authentication_required` | 走令牌刷新→重连流程；失败回登录页 |
| 顶号 | `session.replaced.v1` 推送 | 模态提示"账号在其他设备登录"，回登录页 |

## 3. 总体架构

### 3.1 技术选型

| 维度 | 选择 | 理由 |
|---|---|---|
| 框架 | React 18 + TypeScript + Vite | 组件化适合 HUD 密集界面；类型系统约束协议字段；Vite 与测试客户端代理方案一致 |
| 状态管理 | Zustand | 轻量、无样板代码，按领域切 store，与"快照轮询+本地插值"模型契合 |
| 协议 | protobufjs（运行时反射加载 proto 副本） | 沿用 `tools/web-test-client` 已验证方案；codec 可从仓库 `.proto` 确定性重建，避免维护第二份字段号 |
| 地图渲染 | Canvas 2D（自研渲染循环 + 图层） | 256×256 地图视口裁剪渲染性能足够；避免 PixiJS/WebGL 复杂度；图层化可扩展 |
| UI 样式 | 原生 CSS（CSS 变量 + 深色主题） | 不引入组件库，控制依赖规模与战争风定制自由度 |
| 依赖锁定 | `package-lock.json` 提交仓库；运行时依赖仅 react/react-dom/zustand/protobufjs | 版本可复现；不引入 Mix/裸 erlc 等构建入口，`SLG_WEB/` 不影响 rebar3 构建 |

### 3.2 目录结构

```text
SLG_WEB/
  index.html
  package.json / package-lock.json / tsconfig.json / vite.config.ts
  scripts/sync-proto.mjs            # predev/prebuild 从 apps/slg_protocol/priv/proto 同步 proto 副本
  public/slg_protocol_v1.proto      # 构建时自动同步的契约副本（不手工编辑）
  src/
    main.tsx / app.tsx              # React 入口与路由（登录页 ↔ 游戏主界面）
    protocol/
      protocol.ts                   # Envelope 编解码 + uint64 字符串化（移植测试客户端）
      messages.ts                   # message_type → payload 类型映射 + 全部消息的 TS 类型
    api/
      http-client.ts                # 注册/登录/刷新/注销/健康检查；command_id 与 X-Correlation-ID 生成
      ws-client.ts                  # WS 连接、鉴权、请求配对、心跳、断线事件（移植并扩展）
      errors.ts                     # 错误码分类、retryable 判定、人话文案映射
    state/
      auth-store.ts                 # 令牌生命周期、玩家摘要、登录态机、自动刷新调度
      game-store.ts                 # 快照缓存、资源本地插值、建筑/部队状态、轮询编排
      world-store.ts                # 地图瓦片缓存（按 version 失效）、要塞、行军、视野加载调度
    map/
      camera.ts                     # 视口状态（中心点、格宽）、平移缩放换算
      renderer.ts                   # 渲染循环：脏标记 + requestAnimationFrame
      layers/terrain.ts | buildings.ts | troops.ts | marches.ts | overlay.ts
      minimap.ts                    # 小地图离屏采样与点击跳转
    view/
      auth/                         # 登录注册页、注册 Saga 进度过渡页
      game/                         # 主界面：顶栏、城市面板、地块详情、部队面板、toast、顶号弹窗
      ui/                           # 按钮、进度环、弹窗、状态点等基础组件
    style/                          # CSS 变量与主题
```

### 3.3 分层与数据流

```text
view (React 组件)
  │  读
  ▼
state (Zustand stores) ──► map/renderer (Canvas，独立渲染循环，读 world/game store)
  │  调用                          ▲
  ▼                                │ 快照/视野数据
api (http-client / ws-client)
  │  Envelope 编解码
  ▼
protocol (protobufjs + proto 副本)
```

- 组件不直接触碰 WS/HTTP；所有请求经 store 的 action 发起，响应写回 store，组件订阅渲染。
- Canvas 渲染器不持有业务状态，每帧从 world/game store 读取瓦片、建筑、部队、行军并按视口裁剪绘制；
  store 数据不变时跳过重绘（脏标记）。
- 单一数据方向保证"服务端权威快照"是唯一事实来源，本地插值只是展示层的平滑手段。

### 3.4 关键机制设计

1. **幂等与重试**：每次写操作生成 `cmd-<32hex>` 形式的 command_id；用户点"重试"复用原 ID，
   点"新操作"才生成新 ID。可重试错误指数退避（1s/2s/4s…上限 30s），不可重试错误走文案提示。
2. **心跳**：每 25 秒发送 `ping.request.v1`，5 秒未收到 pong 判定半开连接，主动关闭进入重连流程；
   同时用 pong 的 `server_time_ms` 估算本地时钟偏移，供倒计时展示校准（仅展示层，不用于权威判定）。
3. **断线重连**：指数退避重连；重连前检查 access token 是否临近过期（TTL 900 秒），过期先走
   refresh 轮换再连接；重连成功后重拉玩家快照与当前视口地图。
4. **令牌存储**：refresh token 存 localStorage（30 天有效、轮换式，泄露面受轮换限制）；
   access token 仅存内存。页面刷新后用 refresh token 换新 access token 恢复会话；
   refresh 失败（`invalid_refresh_token`）清空存储回登录页。任何日志、toast、控制台输出不得包含 token。
5. **状态同步（轮询为主）**：
   - 玩家快照：主界面每 5 秒轮询（页面隐藏时暂停）；
   - 完成对齐：建筑升级倒计时归零（按服务端 finish_at）时立即主动拉一次快照；若仍 upgrading
     （服务端 scheduler 约 1 秒 tick 后才落库），1 秒后重试一次，再回落常规轮询——避免"剩余 0 秒"
     状态卡顿最长 5 秒；
   - 异步实体（要塞/行军/任务）：创建后每 2 秒查询对应 status，终态即停，最多 120 次；
   - 轮询器统一由 game-store 编排，页面隐藏（visibilitychange）、断线、登出时全部取消，避免无上限请求。
6. **资源插值**：资源条按 `min(capacity, amount + rate × 距上次快照秒数)` 每秒本地推进展示，
   每次快照到达时以服务端值为准校准（服务端按整秒惰性结算，前端展示取整）。
7. **行军动画**：以服务端返回的 `path`、`started_at`、`arrive_at` 插值部队位置并绘制路径折线；
   不向服务端发送任何逐格移动。动画结束后仍以 march status 轮询的终态和刷新后的快照坐标为准。
8. **uint64 精度**：解码统一 `longs: String`，所有 ID（player/building/troop/march/task）在状态层
   一律为字符串，编码边界再还原为 Long。
9. **时钟权威**：所有完成判定（建筑 finish_at、行军 arrive_at、要塞 finish_at）以服务端字段为准；
   本地倒计时仅作展示，收到快照/status 即重新对齐。
10. **视野请求治理**：拖拽/缩放期间的视野加载做四层节制——相机静止约 120ms 后才发请求（防抖）；
    以视野键（world_id + 取整中心 + 半径档位）做在途去重，键相同直接跳过；瓦片缓存命中的块不再
    请求；每连接并发 map.view 上限 2。注意 `map_view_in_flight` 只在重发同一 command_id 时触发，
    挡不住新 command_id 洪泛，真正的过载信号是 `world_service_busy`（可重试，指数退避）。迟到的
    响应不产生 UI 副作用，地形瓦片仍可入缓存复用。

## 4. UI 设计（深色战争风）

### 4.1 设计语言

- **色板**：背景深蓝黑系（页面 `#0b1220`、面板 `#111a2c`/85% 不透明、描边 `#2a3a55`）；
  金色强调（主按钮/等级/标题 `#d4a94e`，hover `#e6bd63`）；文字主 `#e8e2d0`、次 `#8b96a8`。
- **四资源专属色**：木 `#8f6b3f`、石 `#9aa3ad`、铁 `#6e8fa8`、粮 `#a8974f`。
- **语义色**：成功 `#5fa86f`、警告 `#d4a94e`、错误 `#c25450`、不可通行地形 `#4a4f57`。
- **形**：HUD 面板四角悬浮、1px 描边 + 微投影 + 半透明底板；按钮用切角（clip-path）营造军事质感；
  标题用衬线感中文字体栈（`"Noto Serif SC", "Source Han Serif SC", serif`），正文用系统无衬线栈。
- **动效**：资源数字滚动、升级进度环、行军路径流动虚线、面板入场 150ms 淡入；克制、不打断操作。

### 4.2 登录/注册页

```text
┌──────────────────────────────────────────────────────────┐
│            （深色氛围背景：暗色山脉剪影 + 星空）             │
│                                                          │
│                     ⚔ 开 拓 之 境 ⚔                       │
│                                                          │
│                ┌────────────────────────┐                │
│                │   ┌───────┬────────┐   │                │
│                │   │  登 录 │  注 册  │   │  ← Tab 切换   │
│                │   └───────┴────────┘   │                │
│                │   账号                  │                │
│                │   [__________________]  │                │
│                │   密码                  │                │
│                │   [__________________]  │                │
│                │   确认密码（仅注册）      │                │
│                │   [__________________]  │                │
│                │                         │                │
│                │    ┌───────────────┐    │                │
│                │    │   进 入 世 界   │    │                │
│                │    └───────────────┘    │                │
│                └────────────────────────┘                │
│                                                          │
│          服务状态 ● 就绪        协议版本 v1                │
└──────────────────────────────────────────────────────────┘
```

交互细节：

- 字段**实时**前端校验并内联提示（与服务端规则一致）：账号 3–32 位小写字母/数字/下划线
  （输入自动转小写）；密码 8–128 字节；注册页额外做两次输入一致性校验。前端校验只是体验优化，
  服务端校验仍是权威。
- 提交按钮带 loading 态，禁止重复提交；可重试错误自动退避重试（复用 command_id）。
- **注册提交后进入 Saga 进度过渡态**：显示"正在开拓领土…"进度指示，每 2 秒轮询
  `GET /v1/registrations/{id}`；`completed` 后自动使用刚注册的账号密码登录进入主界面；
  `failed` 显示 `last_error_code` 文案（如 `world_full` → "世界出生点已满，请稍后再试"）。
- 错误文案映射（节选）：`invalid_credentials` → "账号或密码错误"；`account_exists` → "账号已存在，请直接登录"；
  `auth_busy`/`storage_unavailable` → "服务繁忙，正在重试…"。
- 登录成功若返回 `registration_status: pending`，同样进入注册进度页等待角色初始化完成。
- 底部服务状态点轮询 `/health/ready`（就绪/维护两态），未就绪时禁用提交按钮。

### 4.3 游戏主界面

```text
┌────────────────────────────────────────────────────────────────────┐
│ ⚔ 主城(12,8)   ⬢木 1,240/10k +2/s ⬢石 980/10k ⬢铁 1,001/10k       │
│                 ⬢粮 1,100/10k                        连接 ● 已认证 │
├──────────────────────────────────────────────────────────────┬─────┤
│                                                              │ 小地图 │
│                                                              │─────│
│                    Canvas 世界地图（全屏主视觉）                │ 部队  │
│                                                              │ 列表  │
│         🏰 主城 + 3×3 领地虚线框                                │     │
│                    ⚑ 部队（沿路径流动动画）                     │     │
│                                                              │     │
│                              ┌─────────────────┐             │     │
│                              │ 地块 (28,35)     │             │     │
│                              │ 平原 · 可通行     │             │     │
│                              │ ▣ 建造要塞(200木/200石,120s)│   │     │
│                              │ ➤ 行军至此        │             │     │
│                              └─────────────────┘             │     │
├──────────────────────────────────────────────────────────────┴─────┤
│ [🏛 城市]   ⏳ 升级中: 伐木场 32s                       ⚑部队1·待命 │
└────────────────────────────────────────────────────────────────────┘
```

组成与交互：

- **顶栏（HUD）**：左侧城名与坐标；四资源条（数字滚动 + 容量 + 产速，接近容量时数字变金色警示）；
  右侧连接状态点（连接中/已认证/断线重试中，断线时显示倒计时）。
- **Canvas 地图**：
  - 拖拽平移、滚轮缩放（格宽 24–64px 分档）；双击定位到主城。
  - 地形程序化着色：平原草绿、森林深绿带纹理、山灰褐、水深蓝；不可通行地形加斜线纹理。
  - 主城绘制城徽 + 3×3 领地虚线边框（要塞合法建造区，与服务端 territory_radius=1 一致）。
  - 视野按视口分块加载：以当前中心请求 `map.view`（缩放粗时半径 16、细时 8，均不超上限），
    瓦片以 `(x,y)` 缓存并按 version 失效；小地图反映已探索区域。响应中的 `buildings` 投影与
    自有要塞注册表合并后驱动要塞图层，他人要塞按 player_id 区分归属配色。
  - 点选地块弹出右侧详情面板：坐标、地形、通行性、占用（要塞状态/归属，来自 `buildings` 投影
    与自有实体）；按地块资格显示操作按钮——
    领地内可通行空格显示"建造要塞"，任意可通行格显示"行军至此"（需选中部队）。
    `buildings` 是加性字段：新网页端连接旧服务端时会得到空列表，必须将其视为“占用数据不可用”，
    仅以自身已创建要塞作保守渲染，不能据此承诺视野内没有他人要塞；提交仍以 `tile_occupied` 为最终裁决。
  - 要塞（含他人）：建造中显示半透明轮廓 + 倒计时环（自有要塞按轮询进度，他人要塞按 finish_at
    推算），完成切换实体图标。
  - 行军：路径折线流动动画 + 部队旗帜按插值位置移动；`awaiting_source_confirm` 阶段显示"交接中"微标。
- **右侧部队列表面板**：每支部队显示编号、状态（待命/行军中）、单位数、权威坐标；行军中点击定位。
- **底部状态条**：城市入口按钮；进行中的升级摘要（建筑名 + 倒计时）；选中部队摘要。
- **城市面板（点击"城市"从右侧滑出的抽屉）**：

```text
┌──────────────────────────────────────┐
│ 主城 · (12,8) · Lv 总览         [×] │
├──────────────────────────────────────┤
│ ┌────────┐ ┌────────┐ ┌────────┐    │
│ │🌲伐木场 │ │⛏采石场 │ │⛏铁矿场 │    │
│ │Lv.3    │ │Lv.2    │ │Lv.1    │ │  │
│ │+3/秒   │ │+2/秒   │ │+1/秒   │    │
│ │[升级▓▓░]│ │[升级 60s│ │[升级60s]│   │
│ │  剩32s │ │  木100] │ │  铁100] │    │
│ └────────┘ └────────┘ └────────┘    │
│ ┌────────┐ ┌────────┐               │
│ │🌾农田   │ │🏛仓库    │               │
│ │Lv.1    │ │Lv.1    │               │
│ │容量10k │ │容量+1k/级│              │
│ └────────┘ └────────┘               │
│ ⚠ 同一时间只能升级一座建筑            │
└──────────────────────────────────────┘
```

  - 卡片显示等级、产出/容量贡献、升级按钮（含成本 tooltip）；升级中变为进度环 + 剩余秒数
    （按 finish_at 倒计时，快照到达即校准）；队列被占时其余按钮置灰并提示。
- **行军确认弹窗**：选中部队 + 点目标格后弹出，显示起点（权威坐标）、目标、（可选增强）按相同
  A* 规则预估的路径与耗时并标注"预估值，以服务端为准"；确认后发送命令。
- **Toast 体系**：右下角堆叠；错误 toast 显示人话文案 + 错误码小字 + retryable 徽标，
  可重试的附带"重试"按钮（复用原 command_id）；成功操作轻量提示（"已开始升级"）。
- **顶号弹窗**：收到 `session.replaced.v1` 或 close 1008 "session replaced" 时模态提示
  "账号在其他设备登录"，确认后清空本地会话回登录页。
- **断线横幅**：非顶号断线时顶部滑入"连接已断开，正在重连（第 N 次）…"横幅，不阻塞 UI；
  重连成功自动消失并重拉快照。

## 5. 具体实现方案

### 5.1 模块职责清单

| 模块 | 职责 | 来源 |
|---|---|---|
| `protocol/protocol.ts` | proto 加载、Envelope 编解码、uint64↔字符串 | 移植 `tools/web-test-client/src/protocol.ts` |
| `protocol/messages.ts` | 21 对 message_type 映射 + 消息 TS 类型 | 改造自 `ws-client.ts` 的 payloadTypes |
| `api/http-client.ts` | 注册/登录/刷新/注销/健康；统一信封解析、错误分类 | 移植 `main.ts` HTTP 部分并组件化 |
| `api/ws-client.ts` | 连接、5 秒鉴权、command_id 配对、10 秒请求超时、心跳、重连事件 | 移植 `GameSocket` 并扩展心跳/重连钩子 |
| `api/errors.ts` | 错误码→分类/文案/retryable；退避计算 | 扩展自 `polling-policy.ts`（保留其 Node 测试） |
| `state/auth-store.ts` | 令牌生命周期（内存 access/localStorage refresh）、刷新调度、登录态机、顶号处理 | 新建 |
| `state/game-store.ts` | 快照轮询与缓存、资源插值 ticker、建筑升级流、部队状态 | 新建 |
| `state/world-store.ts` | 瓦片缓存与视野加载调度（防抖/在途去重/并发上限）、buildings 投影缓存、自有要塞注册表（building_id 轮询锚点）、行军流与轮询 | 新建 |
| `map/*` | camera、渲染循环、地形/建筑/部队/行军/遮罩图层、小地图 | 新建 |
| `view/auth/*`、`view/game/*`、`view/ui/*` | 登录注册页、Saga 进度页、主界面 HUD 全套组件 | 新建 |
| `scripts/sync-proto.mjs` | dev/build 前同步 proto 副本 | 移植 |

### 5.2 核心操作流

**注册流**

1. 表单校验通过 → `POST /v1/accounts/register`（command_id=`reg-<32hex>`）。
2. 201 completed：保存 player 摘要 → 直接进入自动登录。
3. 202 pending：进入 Saga 进度页，每 2 秒 `GET /v1/registrations/{id}`（最多 60 次）；
   `completed` → 自动登录；`failed` → 显示 `last_error_code` 文案并允许换账号重试。
4. 可重试错误退避重试（同 command_id）；`account_exists` → 提示并切换到登录 Tab。

**登录与会话恢复流**

1. `POST /v1/sessions` → 内存保存 access_token、localStorage 保存 refresh_token、记录 expires_at。
2. 连接 WS → 5 秒内 `ws.auth.request.v1` → 校验 `ws.auth.response.v1`（authenticated、player_id）。
3. 发送 `player.snapshot.request.v1` 填充 game-store → 进入主界面；启动 25 秒心跳与快照轮询。
4. 页面刷新恢复：启动时若 localStorage 有 refresh_token → `POST /v1/sessions/refresh` 换新令牌 →
   走第 2 步；refresh 失败则清存储回登录页。注意 refresh 响应只含新令牌、不含 player 摘要（登录
   接口独有），恢复路径的玩家信息以 WS 认证响应的 player_id 与首次快照为准。
5. 令牌过期只影响重连与 HTTP 刷新接口；在线 WS 连接不需要也不支持中途换发令牌。

**城内建筑升级流**

1. 城市面板点击升级 → `city.building.upgrade.request.v1`（building_id）。
2. 响应更新该建筑（state=upgrading、finish_at、task_id）与资源；按钮变进度环倒计时。
3. 每 5 秒快照轮询期间校准；本地倒计时归零时立即主动拉一次快照（仍 upgrading 则 1 秒后重试一次，
   再回落常规轮询）；building 回到 idle 且 level+1 → toast"升级完成"。
4. `city_build_queue_busy`/`building_already_upgrading` → 置灰提示；`insufficient_resources` →
  高亮缺口资源并提示。

**要塞建造流**

1. 地块详情面板点"建造要塞"（仅领地内可通行空格显示）→ `world.build.start.request.v1`。
2. 响应含 building（building_id/task_id/finish_at）→ 地图绘制建造中轮廓 + 倒计时。
3. 每 2 秒 `world.build.status.request.v1`；`completed` 后更新自有要塞注册表并切换图标，同时重拉
   该块视野（要塞图层的显示来源是 map.view 的 buildings 投影）。
4. `tile_occupied`/`world_build_queue_busy`/`insufficient_resources` 按分类提示。

**行军流**

1. 右侧选中待命部队（面板显示权威坐标）→ 点目标格 → 确认弹窗 →
   `world.march.start.request.v1`（start=权威坐标）。
2. 响应含 march（march_id、path、started_at、arrive_at）→ 启动路径动画，部队面板变"行军中"。
3. 每 2 秒 `world.march.status.request.v1`；`awaiting_source_confirm` → 动画结束显示"交接中"；
   `completed` → 停轮询、立即拉玩家快照刷新部队坐标、面板回"待命"。
4. `troop_origin_mismatch` → 自动拉快照回填权威坐标并提示重选目标；
   `unreachable`/`path_too_complex`/`target_not_passable` → 地图标记目标不可达。

### 5.3 里程碑

| 里程碑 | 内容 | 出口标准 |
|---|---|---|
| M1 骨架与认证闭环 | Vite+React 工程、协议层移植、登录/注册页、注册 Saga 轮询、WS 鉴权、心跳、令牌持久化与页面刷新恢复 | 浏览器完成 注册→自动登录→WS 认证→刷新页面免重登→登出 |
| M2 玩家态与城市 | 快照轮询、资源条插值、城市面板、升级流与进度环 | 快照数据驱动 UI；升级全流程含队列冲突提示 |
| M3 世界地图 | Canvas 渲染循环、camera 平移缩放、视野分块加载与瓦片缓存、地块点选详情、主城/领地绘制、小地图 | 流畅浏览 256×256 地图，点选地块信息与服务端一致，视野内要塞（含他人）正确渲染 |
| M4 要塞与行军 | 要塞建造流+倒计时、行军流+路径动画、部队面板、troop_origin_mismatch 自愈 | 要塞与行军全流程可在 UI 内闭环完成 |
| M5 鲁棒性与打磨 | 断线重连横幅、toast 错误体系、顶号弹窗、页面隐藏暂停轮询、性能与视觉打磨、验收冒烟 | 通过 5.4 全部验收标准 |

### 5.4 验收标准

- Chrome/Edge 当前稳定版完成人工冒烟：注册 → 自动登录 → WS 认证 → 快照 → 城建升级 →
  地图浏览 → 要塞建造 → 行军 → 刷新页面免重登 → 顶号弹窗，全程无需直接访问 MySQL/Redis。
- 所有请求与响应按 correlation/command ID 配对；断线重连后不把旧响应绑定到新操作。
- 空闲挂机 10 分钟连接不中断（心跳有效）；手动断网 30 秒恢复后自动重连并重拉快照。
- 异步实体最终状态可观察，失败展示稳定错误码与 retryable 标记，可重试操作支持复用 command_id 的重试。
- 控制台与任何 UI 文案中不存在密码、token、Cookie、数据库凭据或完整连接串。
- codec 可从仓库 `.proto` 确定性重建（sync-proto 脚本），字段号与 Erlang 生成物一致；
  `package-lock.json` 提交，依赖安装可复现。
- `SLG_WEB/` 为纯前端项目，不改变 rebar3 构建、测试与 release 的任何行为。

### 5.5 风险与约束

- **实时事件不可依赖**：outbox 尚无面向连接的 durable relay，`*.changed.v1` 推送未投递；
  一切状态以轮询为准，推送处理仅预留接口。
- **协议版本锁定**：schema_version 固定 1；proto 已发布字段号属兼容契约，前端不得自造字段或复用语义。
- **帧与视野上限**：单帧 64 KiB、视野半径 ≤16（33×33=1089 格），视野加载必须分块、按需、带缓存，
  不得一次拉全图。最坏情况下同一视野还会携带 1089 条要塞快照；现有编码失败即拒绝的语义覆盖病态
  密集响应，客户端不得把空 `buildings` 当作无占用的强承诺。
- **视野建筑投影的存储耦合**：服务端 buildings 查询失败按 fail-closed 直接拒绝整个 map.view
  （可重试 `world_store_unavailable`），防止客户端把存储故障误判为空地；前端按可重试退避处理，
  不得当作"无建筑"渲染。
- **uint64 精度**：所有 ID 与数值在 TS 侧为字符串，仅在编码边界转换。
- **本地时钟不可信**：倒计时仅展示；完成判定一律以服务端 finish_at/arrive_at/终态查询为准，
  并用 pong server_time_ms 校准展示偏移。
- **localStorage 风险**：refresh token 有轮换与 30 天 TTL 限制暴露面；access token 不落地；
  任何异常上报必须脱敏。
- **依赖治理**：引入新依赖前检查维护状态与版本锁定；不因前端项目引入新的服务端构建入口。

## 6. 本地运行方式（实现后）

```powershell
# 1. 启动服务端（MySQL/Redis + 网关 8080）
docker compose up --build -d
Invoke-RestMethod http://127.0.0.1:8080/health/ready

# 2. 启动前端开发服务器（5173，代理 /v1 与 /health 到 8080）
cd SLG_WEB
npm install
npm run dev
```

浏览器访问 `http://127.0.0.1:5173`。生产部署形态（静态文件 + 同源反向代理）在 M5 后另行评审，
不在本计划书范围内展开。
