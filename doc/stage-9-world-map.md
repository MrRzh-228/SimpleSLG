# 第 9 周：确定性世界地图与只读 Partition 投影

本阶段完成 256×256 默认世界、64 个 32×32 逻辑 Partition、MySQL 权威地块表、
受监督 Partition 进程及 WebSocket `GetMapView` 纵向切片。地图地形由版本化配置和
稳定 SHA-256 输入确定生成，Redis/ETS 不承担地块权威状态。

## 地图与坐标不变量

稳定映射为：

```erlang
PartitionId = {WorldId, X div PartitionWidth, Y div PartitionHeight}.
```

坐标范围是 `0..255`，边界、负数、未知世界和超出配置的视野半径都在服务端拒绝。
平原移动成本为 1，森林为 2，山地和水域不可通行；类型权重、seed 与规则来自
`game.v1.json`。注册切片可能分配的出生点及其 3×3 初始领地强制生成平原，避免玩家
聚合与世界地图对同一坐标给出矛盾结果。

## 权威数据与恢复

migration 19 创建 `tiles`，以 `(world_id, x, y)` 为主键，并保存稳定 Partition 坐标、
地形、通行规则和版本。地图 bootstrap 使用受监督 temporary worker 执行批量 MySQL I/O：

1. 幂等补齐缺失地块；
2. 分 Partition 读取 MySQL；
3. 与当前确定性配置逐块校验；
4. 启动 64 个受监督只读投影进程。

配置与已持久化地图不一致时进入可观测的 retrying/not-ready 状态，不会自动覆盖线上地形。
Partition 崩溃后由 dynamic supervisor 使用原始 child spec 重建内存投影。

## 第 9 周 owner 边界

本阶段 Partition 进程只处理有界只读视野查询，不接受地块写命令。多个 world 节点可以
加载同一 MySQL 投影，因为它们都没有写权限；进程存在、`pg` 服务成员或 Gateway hash
结果都不代表权威 owner。第 10 周必须先取得 MySQL lease 并携带有效 epoch，才能开放
地块占用等写路径，旧 owner 写入必须被 fencing。

## 协议与查询

认证 WebSocket 新增：

- `map.view.request.v1`：世界、中心坐标和半径；
- `map.view.response.v1`：裁剪后的边界及按坐标排序的地块快照。

Gateway 只向协议层投影公开地块字段，不泄露内部 `partition_x/partition_y`。视野跨越
Partition 时 facade 合并多个本地投影；任一投影不可用时返回可重试错误，不返回不完整视图。

## 验证

EUnit 覆盖坐标映射、边界裁剪、跨 Partition 选择、确定性生成、出生领地通行及投影漂移。
Common Test 覆盖 64 Partition 启动、跨边界查询、真实 MySQL 65,536 地块持久化、migration
中断恢复、Partition 崩溃重建，以及认证 WebSocket 的 `GetMapView` 端到端路径。

### 兼容、readiness 与背压证据边界

- `schema_version=1` 已发布配置可缺省 `max_view_radius` 与 `terrain`；加载器先补入固定、
  可校验的兼容默认值，再发布统一快照。fixture 位于
  `apps/slg_core/test/fixtures/game.v1.legacy.json`。
- migration 19 的版本记录以完整 effect contract 为前提：列定义、复合主键、Partition
  索引、world 外键以及 terrain/movement/version CHECK 任一不匹配都会中止。真实 MySQL
  suite 会构造同名残缺表并确认不会误记 migration。
- `version` 是 canonical 地块快照的正整数版本；数据库拒绝 `version <= 0`，bootstrap
  发现版本漂移后保持 not-ready，真实 MySQL suite 验证漂移行不会被覆盖。
- Gateway ready 响应包含 `world_nodes` 与 `world_ready`。后者只在严格短 deadline 内经
  `slg_world_api:health/0` 探测到至少一个 ready world 时为真。
- `map.view` 的远端 failover 在受监督 temporary worker 中执行，Cowboy callback 只做
  本地 admission。全局 `world_max_in_flight` 限制积压，worker 的有限超时和 temporary
  生命周期保证调用方断开后最终释放配额。

真实依赖用例只有在 `SLG_REAL_DB_TESTS=true` 下才执行；普通 Windows EUnit/CT 跳过它们，
不得据此宣称真实 MySQL 或网络路径已通过。`slg_account_real_SUITE` 使用真实 TCP upgrade、
masked WebSocket 二进制帧和 Protobuf 请求/响应验证 Cowboy E2E，而不是直接调用 callback。
