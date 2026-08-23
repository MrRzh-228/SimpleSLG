-module(slg_world_config).

%% @doc 世界地图只读取版本化配置，并在此转换为领域使用的稳定键。
%% Partition 映射参数一旦产生持久地块就不能原地修改，变更必须通过后续 migration 演进。

-export([world/0, bootstrap_mode/0, bootstrap_retry_ms/0, lease_duration_seconds/0,
    lease_renew_interval_ms/0, lease_retry_ms/0, lease_tick_ms/0,
    lease_max_in_flight/0, lease_max_in_flight/2, lease_max_pending/0, lease_now_ms/0,
    fort_rule/0, command_max_in_flight/0, command_max_pending/0,
    command_timeout_ms/0, command_repository_module/0, march_rule/0,
    final_dml_barrier/3]).

-type world_config() :: #{
    world_id := pos_integer(),
    world_name := binary(),
    width := pos_integer(),
    height := pos_integer(),
    partition_width := pos_integer(),
    partition_height := pos_integer(),
    max_view_radius := non_neg_integer(),
    spawn_margin := non_neg_integer(),
    spawn_spacing := pos_integer(),
    territory_radius := non_neg_integer(),
    terrain_seed := integer(),
    terrain_distribution := map(),
    terrain_rules := map()
}.

-type march_rule() :: #{
    speed_units_per_second := pos_integer(),
    max_search_nodes := pos_integer(),
    max_path_length := pos_integer(),
    config_version := binary()
}.

-spec world() -> world_config().
world() ->
    Config = slg_core_config:get([<<"world">>]),
    Terrain = maps:get(<<"terrain">>, Config),
    #{world_id => maps:get(<<"default_world_id">>, Config),
        world_name => maps:get(<<"default_world_name">>, Config),
        width => maps:get(<<"width">>, Config),
        height => maps:get(<<"height">>, Config),
        partition_width => maps:get(<<"partition_width">>, Config),
        partition_height => maps:get(<<"partition_height">>, Config),
        max_view_radius => maps:get(<<"max_view_radius">>, Config),
        spawn_margin => maps:get(<<"spawn_margin">>, Config),
        spawn_spacing => maps:get(<<"spawn_spacing">>, Config),
        territory_radius => maps:get(<<"territory_radius">>, Config),
        terrain_seed => maps:get(<<"seed">>, Terrain),
        terrain_distribution => maps:get(<<"distribution">>, Terrain),
        terrain_rules => maps:get(<<"rules">>, Terrain)}.

%% generated 仅供无数据库的确定性测试；production 默认 persistent，失败时保持 not_ready 并重试。
-spec bootstrap_mode() -> persistent | generated.
bootstrap_mode() ->
    case application:get_env(slg_world, bootstrap_mode, persistent) of
        persistent -> persistent;
        generated -> generated;
        Value -> error({invalid_world_config, bootstrap_mode, Value})
    end.

-spec bootstrap_retry_ms() -> pos_integer().
bootstrap_retry_ms() ->
    case application:get_env(slg_world, bootstrap_retry_ms, 1000) of
        Value when is_integer(Value), Value >= 100, Value =< 60000 -> Value;
        Value -> error({invalid_world_config, bootstrap_retry_ms, Value})
    end.

-spec lease_duration_seconds() -> pos_integer().
lease_duration_seconds() -> bounded(lease_duration_seconds, 15, 3, 300).
-spec lease_renew_interval_ms() -> pos_integer().
lease_renew_interval_ms() -> bounded(lease_renew_interval_ms, 5000, 100, 60000).
-spec lease_retry_ms() -> pos_integer().
lease_retry_ms() -> bounded(lease_retry_ms, 1000, 100, 60000).
-spec lease_tick_ms() -> pos_integer().
lease_tick_ms() -> bounded(lease_tick_ms, 250, 50, 5000).
-spec lease_max_in_flight() -> pos_integer().
lease_max_in_flight() ->
    Configured = bounded(lease_max_in_flight, 3, 1, 16),
    lease_max_in_flight(Configured, slg_store_api:mysql_pool_capacity()).

%% @doc lease 续约是安全关键后台流量，但不能吃满共享 MySQL pool；pool 大于 1 时
%% 至少保留一条连接给状态查询和世界命令，避免正常续约窗口制造 world_store_busy。
-spec lease_max_in_flight(pos_integer(), pos_integer()) -> pos_integer().
lease_max_in_flight(Configured, MysqlPoolCapacity)
        when Configured > 0, MysqlPoolCapacity > 0 ->
    min(Configured, max(1, MysqlPoolCapacity - 1)).
-spec lease_max_pending() -> pos_integer().
lease_max_pending() -> bounded(lease_max_pending, 128, 64, 1024).

%% monotonic clock 只用于节点内 deadline；测试可替换模块以显式触发失租，不做真实等待。
-spec lease_now_ms() -> integer().
lease_now_ms() ->
    case application:get_env(slg_world, lease_clock_module, undefined) of
        undefined -> erlang:monotonic_time(millisecond);
        Module when is_atom(Module) -> Module:monotonic_ms()
    end.

%% @doc fort 成本和时长只从版本化配置读取，客户端 payload 与 callback 不参与平衡计算。
-spec fort_rule() -> map().
fort_rule() -> slg_core_config:get([<<"world_buildings">>, <<"fort">>]).

%% @doc 行军速度、A* 搜索节点数与路径长度均来自版本化配置；节点不得各自猜默认值。
-spec march_rule() -> march_rule().
march_rule() ->
    Rule = slg_core_config:get([<<"marching">>]),
    #{speed_units_per_second => maps:get(<<"speed_units_per_second">>, Rule),
        max_search_nodes => maps:get(<<"max_search_nodes">>, Rule),
        max_path_length => maps:get(<<"max_path_length">>, Rule),
        config_version => slg_core_config:get([<<"game_version">>])}.

-spec command_max_in_flight() -> pos_integer().
command_max_in_flight() -> bounded(command_max_in_flight, 8, 1, 32).
-spec command_max_pending() -> pos_integer().
command_max_pending() -> bounded(command_max_pending, 128, 1, 1024).
-spec command_timeout_ms() -> pos_integer().
command_timeout_ms() -> bounded(command_timeout_ms, 10000, 1000, 60000).

%% 测试 seam 仍经过真实 coordinator/supervisor/worker 生命周期，只替换最底层 repository。
-spec command_repository_module() -> module().
command_repository_module() ->
    case application:get_env(slg_world, command_repository_module,
            slg_world_build_repository) of
        Module when is_atom(Module) -> Module;
        Value -> error({invalid_world_config, command_repository_module, Value})
    end.

%% @doc 真实故障 CT 的确定性最终 DML 屏障。production profile 永远编译为 no-op，
%% 即使误设 application env 也无法开启故障注入；TEST profile 的 callback 只允许阻塞
%% 当前受监督 worker，不改变事务数据或持久化 PID/reference。
-spec final_dml_barrier(atom(), before | 'after', map()) -> ok.
-ifdef(TEST).
final_dml_barrier(Point, Phase, Metadata) ->
    case application:get_env(slg_world, final_dml_test_barrier, disabled) of
        disabled -> ok;
        {Module, Controller, BarrierId} when is_atom(Module), is_pid(Controller),
                is_binary(BarrierId) ->
            ok = Module:await_final_dml(Controller, BarrierId, Point, Phase, Metadata);
        Value -> error({invalid_world_test_barrier, Value})
    end.
-else.
final_dml_barrier(_Point, _Phase, _Metadata) -> ok.
-endif.

-spec bounded(atom(), pos_integer(), pos_integer(), pos_integer()) -> pos_integer().
bounded(Key, Default, Min, Max) ->
    case application:get_env(slg_world, Key, Default) of
        Value when is_integer(Value), Value >= Min, Value =< Max -> Value;
        Value -> error({invalid_world_config, Key, Value})
    end.
