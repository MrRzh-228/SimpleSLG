-module(slg_world_tests).

-include_lib("eunit/include/eunit.hrl").

-export([start_link/4, bootstrap_test_worker_init/5, acquire_partition_lease/3,
    renew_partition_lease/4, monotonic_ms/0]).

partition_mapping_boundaries_test() ->
    World = world(),
    ?assertEqual({ok, {1, 0, 0}}, slg_world_map:partition_id(1, 0, 0, World)),
    ?assertEqual({ok, {1, 0, 0}}, slg_world_map:partition_id(1, 31, 31, World)),
    ?assertEqual({ok, {1, 1, 1}}, slg_world_map:partition_id(1, 32, 32, World)),
    ?assertEqual({error, invalid_coordinate},
        slg_world_map:partition_id(1, -1, 0, World)),
    ?assertEqual({error, invalid_coordinate},
        slg_world_map:partition_id(1, 64, 0, World)),
    ?assertEqual({error, world_not_found},
        slg_world_map:partition_id(2, 0, 0, World)).

all_partitions_are_stable_test() ->
    ?assertEqual([{1, 0, 0}, {1, 1, 0}, {1, 0, 1}, {1, 1, 1}],
        slg_world_map:all_partition_ids(world())).

view_bounds_and_cross_partition_test() ->
    World = world(),
    ?assertEqual({ok, #{min_x => 0, min_y => 0, max_x => 2, max_y => 2}},
        slg_world_map:view_bounds(0, 0, 2, World)),
    {ok, Bounds} = slg_world_map:view_bounds(31, 31, 2, World),
    ?assertEqual([{1, 0, 0}, {1, 1, 0}, {1, 0, 1}, {1, 1, 1}],
        slg_world_map:partitions_for_bounds(1, Bounds, World)),
    ?assertEqual({error, invalid_view_radius},
        slg_world_map:view_bounds(1, 1, 17, World)).

terrain_generation_is_deterministic_test() ->
    World = world(),
    First = slg_world_map:generate_partition({1, 0, 0}, World),
    Second = slg_world_map:generate_partition({1, 0, 0}, World),
    ?assertEqual(First, Second),
    ?assertEqual(1024, length(First)),
    ?assertEqual(ok, slg_world_map:validate_partition({1, 0, 0}, First, World)).

astar_cost_unreachable_and_limits_test() ->
    Terrain = #{{0, 0} => 1, {1, 0} => 2, {2, 0} => 1,
        {0, 1} => 1, {2, 1} => 1},
    Limits = #{max_search_nodes => 20, max_path_length => 10},
    {ok, Result} = slg_world_pathfinding:find({0, 0}, {2, 0}, Terrain, Limits),
    ?assertEqual([{0, 0}, {1, 0}, {2, 0}], maps:get(path, Result)),
    ?assertEqual(3, maps:get(total_cost, Result)),
    ?assertEqual(2, slg_world_pathfinding:duration_seconds(3, 2)),
    ?assertEqual({error, unreachable},
        slg_world_pathfinding:find({0, 0}, {2, 1}, maps:remove({1, 0}, Terrain), Limits)),
    ?assertEqual({error, path_too_complex},
        slg_world_pathfinding:find({0, 0}, {2, 0}, Terrain,
            Limits#{max_search_nodes := 1})),
    ?assertEqual({error, path_too_complex},
        slg_world_pathfinding:find({0, 0}, {2, 0}, Terrain,
            Limits#{max_path_length := 2})).

terrain_window_is_bounded_by_search_and_path_budgets_test() ->
    World = #{width => 1000, height => 1000},
    Limits = #{max_search_nodes => 64, max_path_length => 32},
    {ok, Window} = slg_world_pathfinding:terrain_window(
        {100, 100}, {104, 100}, World, Limits),
    ?assert(maps:get(max_tiles, Window) =< 64),
    ?assertEqual(true, maps:get(truncated, Window)),
    ?assertEqual({error, path_too_complex},
        slg_world_pathfinding:terrain_window({0, 0}, {100, 0}, World, Limits)),
    ?assertEqual({error, path_too_complex},
        slg_world_pathfinding:terrain_window({0, 0}, {20, 20}, World,
            Limits#{max_search_nodes := 16, max_path_length := 100})).

march_ids_are_stable_and_domain_separated_test() ->
    CommandId = <<"march-command-0001">>,
    MarchId = slg_world_march:march_id(CommandId),
    ?assertEqual(MarchId, slg_world_march:march_id(CommandId)),
    ?assertEqual(slg_world_march:arrival_task_id(CommandId),
        slg_world_march:arrival_task_id(CommandId)),
    ?assertNotEqual(slg_world_march:arrival_task_id(CommandId),
        slg_world_march:source_confirm_task_id(MarchId)),
    Request = #{troop_id => 7, world_id => 1, start_x => 1, start_y => 2,
        target_x => 3, target_y => 4},
    ?assertNotEqual(slg_world_march:request_hash(Request),
        slg_world_march:request_hash(Request#{target_y := 5})).

troop_start_validation_distinguishes_stale_origin_test() ->
    Actual = {1, 0, 4},
    ?assertEqual(ok, slg_world_march:validate_troop_start(
        <<"idle">>, false, Actual, Actual)),
    ?assertEqual({error, troop_origin_mismatch},
        slg_world_march:validate_troop_start(
            <<"idle">>, false, Actual, {1, 2, 2})),
    ?assertEqual({error, troop_busy}, slg_world_march:validate_troop_start(
        <<"idle">>, true, Actual, Actual)),
    ?assertEqual({error, troop_not_idle}, slg_world_march:validate_troop_start(
        <<"marching">>, true, Actual, Actual)).

lease_background_capacity_reserves_foreground_mysql_test() ->
    ?assertEqual(3, slg_world_config:lease_max_in_flight(4, 4)),
    ?assertEqual(3, slg_world_config:lease_max_in_flight(16, 4)),
    ?assertEqual(1, slg_world_config:lease_max_in_flight(1, 4)),
    %% 单连接环境无法物理保留连接，但仍保持至少一个 worker 以便获得 lease。
    ?assertEqual(1, slg_world_config:lease_max_in_flight(16, 1)),
    ?assertEqual(16, slg_world_config:lease_max_in_flight(16, 64)).

spawn_territory_is_passable_plain_test() ->
    Tiles = slg_world_map:generate_partition({1, 0, 0}, world()),
    Protected = [Tile || Tile = #{x := X, y := Y} <- Tiles,
        X >= 1, X =< 3, Y >= 1, Y =< 3],
    ?assertEqual(9, length(Protected)),
    ?assert(lists:all(fun(#{terrain_type := Type, passable := Passable,
            move_cost := Cost}) ->
        Type =:= <<"plain">> andalso Passable andalso Cost =:= 1
    end, Protected)).

last_spawn_territory_is_passable_plain_test() ->
    Tiles = slg_world_map:generate_partition({1, 1, 1}, world()),
    Protected = [Tile || Tile = #{x := X, y := Y} <- Tiles,
        X >= 57, X =< 59, Y >= 57, Y =< 59],
    ?assertEqual(9, length(Protected)),
    ?assert(lists:all(fun(#{terrain_type := Type, passable := Passable}) ->
        Type =:= <<"plain">> andalso Passable
    end, Protected)).

projection_drift_is_rejected_test() ->
    World = world(),
    [First | Rest] = slg_world_map:generate_partition({1, 0, 0}, World),
    Drifted = [First#{terrain_type := <<"water">>, passable := false, move_cost := 0} | Rest],
    ?assertEqual({error, projection_drift},
        slg_world_map:validate_partition({1, 0, 0}, Drifted, World)).

version_drift_is_rejected_test() ->
    World = world(),
    [First | Rest] = slg_world_map:generate_partition({1, 0, 0}, World),
    Drifted = [First#{version := 2} | Rest],
    ?assertEqual({error, projection_drift},
        slg_world_map:validate_partition({1, 0, 0}, Drifted, World)).

fort_target_and_resource_rules_test() ->
    slg_core_config:put((core_config())#{<<"world_buildings">> => #{<<"fort">> =>
        #{<<"duration_seconds">> => 120,
            <<"cost">> => #{<<"wood">> => 20, <<"stone">> => 10}}}}),
    try
        ?assertEqual({ok, #{duration_seconds => 120,
            cost => #{<<"wood">> => 20, <<"stone">> => 10}}},
            slg_world_fort:plan(<<"fort">>)),
        ?assertEqual(ok, slg_world_fort:validate_target(3, 2, 2, 2)),
        ?assertEqual({error, tile_occupied_by_city},
            slg_world_fort:validate_target(2, 2, 2, 2)),
        ?assertEqual({error, tile_not_owned},
            slg_world_fort:validate_target(4, 2, 2, 2)),
        Resources = [#{resource_type => <<"wood">>, amount => 10, capacity => 100,
                rate_per_second => 2, settled_at => 90, version => 1},
            #{resource_type => <<"stone">>, amount => 20, capacity => 100,
                rate_per_second => 0, settled_at => 90, version => 1}],
        {ok, [Wood, Stone]} = slg_world_fort:settle_and_consume(Resources,
            #{<<"wood">> => 20, <<"stone">> => 10}, 100),
        ?assertEqual(10, maps:get(amount, Wood)),
        ?assertEqual(10, maps:get(amount, Stone)),
        ?assertEqual({error, insufficient_resources},
            slg_world_fort:settle_and_consume(Resources, #{<<"wood">> => 999}, 100))
    after slg_core_config:erase()
    end.

fort_resource_clock_rollback_preserves_settlement_watermark_test() ->
    Resource = #{resource_type => <<"wood">>, amount => 100, capacity => 1000,
        rate_per_second => 2, settled_at => 100, version => 1},
    {ok, [Settled]} = slg_world_fort:settle_and_consume([Resource], #{}, 90),
    ?assertEqual(100, maps:get(amount, Settled)),
    ?assertEqual(100, maps:get(settled_at, Settled)).

partition_write_owner_and_stale_epoch_test() ->
    PartitionId = {1, 0, 0},
    {ok, Pid} = slg_world_partition:start_link(PartitionId, []),
    unlink(Pid),
    Owner = <<"stable-owner">>,
    Deadline = erlang:monotonic_time(millisecond) + 5000,
    try
        Pid ! {slg_world_lease_state, PartitionId, Owner, 4, Deadline},
        ?assertEqual(ok, eventually(fun() ->
            maps:get(ownership, slg_world_partition:ownership(Pid)) =:= write_owner
        end, 500)),
        ?assertEqual(ok, slg_world_partition:authorize_write(Pid, Owner, 4)),
        ?assertMatch({error, #{class := not_owner}},
            slg_world_partition:authorize_write(Pid, Owner, 3)),
        Pid ! {slg_world_lease_state, PartitionId, read_only},
        ?assertEqual(ok, eventually(fun() ->
            maps:get(ownership, slg_world_partition:ownership(Pid)) =:= read_only
        end, 500)),
        ?assertMatch({error, #{class := not_owner}},
            slg_world_partition:authorize_write(Pid, Owner, 4))
    after
        exit(Pid, shutdown)
    end.

lease_manager_deadline_worker_down_and_late_result_test() ->
    Env = save_lease_env(),
    PreviousStoreClock = application:get_env(slg_store, partition_lease_clock_module),
    ClockKey = {?MODULE, lease_clock},
    ModeKey = {?MODULE, lease_store_mode},
    persistent_term:put(ClockKey, 1000),
    persistent_term:put(ModeKey, success),
    ok = application:set_env(slg_world, lease_clock_module, ?MODULE),
    ok = application:set_env(slg_world, lease_store_module, ?MODULE),
    ok = application:set_env(slg_store, partition_lease_clock_module, ?MODULE),
    ok = application:set_env(slg_world, lease_retry_ms, 60000),
    ok = application:set_env(slg_world, lease_tick_ms, 50),
    {ok, IoSup} = slg_world_lease_io_sup:start_link(), unlink(IoSup),
    {ok, Manager} = slg_world_lease_manager:start_link(), unlink(Manager),
    PartitionId = {1, 0, 0},
    {ok, Partition} = slg_world_partition:start_link(PartitionId, []), unlink(Partition),
    try
        ?assertEqual(ok, eventually(fun() ->
            maps:get(ownership, slg_world_partition:ownership(Partition)) =:= write_owner
        end, 1000)),
        %% 显式推进 monotonic clock，使 manager 在 tick 上立即失租；随后 acquire worker
        %% 阻塞在测试 store seam，确保可观察 worker DOWN 与迟到 result。
        persistent_term:put(ModeKey, {block, self()}),
        persistent_term:put(ClockKey, 2100),
        Manager ! tick,
        Worker = receive
            {fake_lease_blocked, Pid, PartitionId, _OwnerId, acquire} -> Pid
        after 1000 -> error(lease_worker_not_blocked)
        end,
        {Ref, _Job} = in_flight_job(Worker, sys:get_state(Manager)),
        exit(Worker, kill),
        ?assertEqual(ok, eventually(fun() ->
            maps:get(ownership, slg_world_partition:ownership(Partition)) =:= read_only
        end, 1000)),
        Manager ! {slg_world_lease_io_result, Ref,
            {ok, #{partition_id => PartitionId, owner_id => <<"late-owner">>,
                epoch => 99, remaining_seconds => 30, observed_at_ms => 2100}}},
        receive after 20 -> ok end,
        ?assertEqual(read_only,
            maps:get(ownership, slg_world_partition:ownership(Partition)))
    after
        exit(Partition, shutdown),
        exit(Manager, shutdown),
        exit(IoSup, shutdown),
        persistent_term:erase(ClockKey),
        persistent_term:erase(ModeKey),
        restore_env(slg_store, partition_lease_clock_module, PreviousStoreClock),
        restore_lease_env(Env)
    end.

lease_manager_rebased_route_and_stale_current_job_test() ->
    Env = save_lease_env(),
    PreviousStoreClock = application:get_env(slg_store, partition_lease_clock_module),
    ClockKey = {?MODULE, lease_clock},
    ModeKey = {?MODULE, lease_store_mode},
    %% 该 route 表示 cache 已在 2000ms 完成 aging/rebase；manager 在 2500ms 收到后只应再扣 500ms。
    persistent_term:put(ClockKey, 2500),
    persistent_term:put(ModeKey, {route, 8, 2000}),
    ok = application:set_env(slg_world, lease_clock_module, ?MODULE),
    ok = application:set_env(slg_world, lease_store_module, ?MODULE),
    ok = application:set_env(slg_store, partition_lease_clock_module, ?MODULE),
    ok = application:set_env(slg_world, lease_retry_ms, 60000),
    ok = application:set_env(slg_world, lease_tick_ms, 50),
    {ok, IoSup} = slg_world_lease_io_sup:start_link(), unlink(IoSup),
    {ok, Manager} = slg_world_lease_manager:start_link(), unlink(Manager),
    PartitionId = {1, 0, 0},
    {ok, Partition} = slg_world_partition:start_link(PartitionId, []), unlink(Partition),
    try
        ?assertEqual(ok, eventually(fun() ->
            maps:get(ownership, slg_world_partition:ownership(Partition)) =:= write_owner
        end, 1000)),
        Ownership = slg_world_partition:ownership(Partition),
        %% 8s 在 manager 中仅扣新增的 500ms（向上取整 1s），本地 deadline 为 9500；
        %% 它也不超过 cache aging 前的权威安全 deadline 10000。
        ?assertEqual(9500, maps:get(lease_deadline_ms, Ownership)),
        ?assert(maps:get(lease_deadline_ms, Ownership) =< 10000),

        persistent_term:put(ModeKey, {block, self()}),
        persistent_term:put(ClockKey, 9500),
        Manager ! tick,
        Worker = receive
            {fake_lease_blocked, Pid, PartitionId, _OwnerId, acquire} -> Pid
        after 1000 -> error(stale_lease_worker_not_blocked)
        end,
        {_Ref, _Job} = in_flight_job(Worker, sys:get_state(Manager)),
        %% worker 仍是当前 generation/current job，但结果在 I/O 中停留满 30s；manager 必须 age 到 0
        %% 并保持 read_only，不能从响应到达时重新获得 30s 写权限。
        persistent_term:put(ClockKey, 39500),
        Worker ! continue,
        ?assertEqual(ok, eventually(fun() ->
            Status = slg_world_lease_manager:status(),
            maps:get(in_flight, Status) =:= 0 andalso
                maps:get(ownership, slg_world_partition:ownership(Partition)) =:= read_only
        end, 1000))
    after
        exit(Partition, shutdown),
        exit(Manager, shutdown),
        exit(IoSup, shutdown),
        persistent_term:erase(ClockKey),
        persistent_term:erase(ModeKey),
        restore_env(slg_store, partition_lease_clock_module, PreviousStoreClock),
        restore_lease_env(Env)
    end.

lease_manager_restart_rebuilds_partition_projection_test() ->
    Env = save_lease_env(),
    PreviousStoreClock = application:get_env(slg_store, partition_lease_clock_module),
    ClockKey = {?MODULE, lease_clock},
    ModeKey = {?MODULE, lease_store_mode},
    persistent_term:put(ClockKey, 1000),
    persistent_term:put(ModeKey, success_long),
    slg_core_config:put(core_config()),
    ok = application:set_env(slg_world, bootstrap_mode, generated),
    ok = application:set_env(slg_world, lease_clock_module, ?MODULE),
    ok = application:set_env(slg_world, lease_store_module, ?MODULE),
    ok = application:set_env(slg_store, partition_lease_clock_module, ?MODULE),
    {ok, Sup} = slg_world_sup:start_link(), unlink(Sup),
    PartitionId = {1, 0, 0},
    try
        ?assertEqual(ok, eventually(fun() ->
            case slg_world_partition_sup:partition_pid(PartitionId) of
                {ok, Pid} -> maps:get(ownership,
                    slg_world_partition:ownership(Pid)) =:= write_owner;
                _ -> false
            end
        end, 2000)),
        OldManager = whereis(slg_world_lease_manager),
        {ok, OldPartition} = slg_world_partition_sup:partition_pid(PartitionId),
        exit(OldManager, kill),
        ?assertEqual(ok, eventually(fun() ->
            NewManager = whereis(slg_world_lease_manager),
            case slg_world_partition_sup:partition_pid(PartitionId) of
                {ok, NewPartition} when NewManager =/= undefined,
                        NewManager =/= OldManager, NewPartition =/= OldPartition ->
                    maps:get(ownership,
                        slg_world_partition:ownership(NewPartition)) =:= write_owner;
                _ -> false
            end
        end, 3000))
    after
        exit(Sup, shutdown),
        _ = eventually(fun() -> whereis(slg_world_sup) =:= undefined end, 1000),
        slg_core_config:erase(),
        persistent_term:erase(ClockKey),
        persistent_term:erase(ModeKey),
        restore_env(slg_store, partition_lease_clock_module, PreviousStoreClock),
        restore_lease_env(Env)
    end.

bootstrap_worker_kill_retries_current_attempt_test() ->
    PreviousMode = application:get_env(slg_world, bootstrap_mode),
    PreviousRetry = application:get_env(slg_world, bootstrap_retry_ms),
    PreviousWorker = application:get_env(slg_world, bootstrap_worker_module),
    PreviousController = application:get_env(slg_world, bootstrap_test_controller),
    Key = {?MODULE, bootstrap_test_attempt},
    slg_core_config:put(core_config()),
    persistent_term:put(Key, 0),
    ok = application:set_env(slg_world, bootstrap_mode, generated),
    ok = application:set_env(slg_world, bootstrap_retry_ms, 100),
    ok = application:set_env(slg_world, bootstrap_worker_module, ?MODULE),
    ok = application:set_env(slg_world, bootstrap_test_controller, self()),
    {ok, PartitionSup} = slg_world_partition_sup:start_link(),
    unlink(PartitionSup),
    {ok, BootstrapSup} = slg_world_bootstrap_sup:start_link(),
    unlink(BootstrapSup),
    {ok, Coordinator} = slg_world_bootstrap:start_link(),
    unlink(Coordinator),
    try
        FirstWorker = receive
            {bootstrap_test_worker_started, 1, Pid} -> Pid
        after 1000 -> error(first_bootstrap_worker_not_started)
        end,
        exit(FirstWorker, kill),
        ?assertEqual(ok, eventually(fun() ->
            case slg_world_bootstrap:status() of
                #{status := ready, attempt := Attempt} when Attempt >= 2 -> true;
                _ -> false
            end
        end, 1500)),
        ?assertNot(is_process_alive(FirstWorker))
    after
        stop(slg_world_bootstrap),
        stop(slg_world_bootstrap_sup),
        stop(slg_world_partition_sup),
        persistent_term:erase(Key),
        slg_core_config:erase(),
        restore_env(slg_world, bootstrap_mode, PreviousMode),
        restore_env(slg_world, bootstrap_retry_ms, PreviousRetry),
        restore_env(slg_world, bootstrap_worker_module, PreviousWorker),
        restore_env(slg_world, bootstrap_test_controller, PreviousController)
    end.

%% 该 fake worker 只在 EUnit 通过 bootstrap_worker_module 注入。第一次 attempt 在
%% init_ack 后等待 kill，第二次返回 ok，确定性复现 temporary child 无结果退出。
-spec start_link(pid(), reference(), persistent | generated, map()) ->
    {ok, pid()} | {error, term()}.
start_link(Coordinator, AttemptRef, Mode, World) ->
    proc_lib:start_link(?MODULE, bootstrap_test_worker_init,
        [Coordinator, AttemptRef, Mode, World, self()]).

-spec bootstrap_test_worker_init(pid(), reference(), persistent | generated, map(), pid()) ->
    no_return().
bootstrap_test_worker_init(Coordinator, AttemptRef, _Mode, _World, _Starter) ->
    proc_lib:init_ack({ok, self()}),
    Key = {?MODULE, bootstrap_test_attempt},
    Attempt = persistent_term:get(Key, 0) + 1,
    persistent_term:put(Key, Attempt),
    {ok, Controller} = application:get_env(slg_world, bootstrap_test_controller),
    Controller ! {bootstrap_test_worker_started, Attempt, self()},
    case Attempt of
        1 -> receive stop -> exit(normal) end;
        _ ->
            Coordinator ! {world_bootstrap_result, AttemptRef, ok},
            exit(normal)
    end.

%% 以下 facade 仅由 lease_store_module 测试 seam 调用；I/O 仍经过真实 temporary worker
%% 与 supervisor，因而能覆盖 worker DOWN、迟到结果和 coordinator 背压生命周期。
-spec acquire_partition_lease(slg_world_map:partition_id(), binary(), pos_integer()) ->
    {ok, map()}.
acquire_partition_lease(PartitionId, OwnerId, _Duration) ->
    fake_lease_result(PartitionId, OwnerId, acquire).

-spec renew_partition_lease(slg_world_map:partition_id(), binary(), pos_integer(),
    pos_integer()) -> {ok, map()}.
renew_partition_lease(PartitionId, OwnerId, Epoch, _Duration) ->
    fake_lease_result(PartitionId, OwnerId, {renew, Epoch}).

-spec fake_lease_result(slg_world_map:partition_id(), binary(), acquire | {renew, pos_integer()}) ->
    {ok, map()}.
fake_lease_result(PartitionId, OwnerId, Action) ->
    ObservedAt = monotonic_ms(),
    Mode = persistent_term:get({?MODULE, lease_store_mode}, success),
    case Mode of
        {block, Controller} ->
            Kind = case Action of acquire -> acquire; {renew, _} -> renew end,
            Controller ! {fake_lease_blocked, self(), PartitionId, OwnerId, Kind},
            receive continue -> ok end;
        _ -> ok
    end,
    Epoch = case Action of acquire -> 1; {renew, Value} -> Value end,
    {Remaining, RouteObservedAt} = case Mode of
        success -> {1, ObservedAt};
        {route, RouteRemaining, RebasedAt} -> {RouteRemaining, RebasedAt};
        _ -> {30, ObservedAt}
    end,
    {ok, #{partition_id => PartitionId, owner_id => OwnerId,
        epoch => Epoch, remaining_seconds => Remaining,
        observed_at_ms => RouteObservedAt}}.

-spec monotonic_ms() -> integer().
monotonic_ms() -> persistent_term:get({?MODULE, lease_clock}, 0).

-spec in_flight_job(pid(), map()) -> {reference(), map()}.
in_flight_job(Worker, State) ->
    [{Ref, Job}] = [{Ref, Job} || {Ref, Job = #{pid := Pid}}
        <- maps:to_list(maps:get(in_flight, State)), Pid =:= Worker],
    {Ref, Job}.

-spec save_lease_env() -> map().
save_lease_env() -> maps:from_list([{Key, application:get_env(slg_world, Key)} || Key <-
    [bootstrap_mode, lease_clock_module, lease_store_module, lease_retry_ms, lease_tick_ms]]).

-spec restore_lease_env(map()) -> ok.
restore_lease_env(Env) ->
    maps:foreach(fun(Key, Value) -> restore_env(slg_world, Key, Value) end, Env),
    ok.

-spec eventually(fun(() -> boolean()), integer()) -> ok | {error, timeout}.
eventually(_Fun, Remaining) when Remaining =< 0 -> {error, timeout};
eventually(Fun, Remaining) ->
    case Fun() of
        true -> ok;
        false -> receive after 10 -> eventually(Fun, Remaining - 10) end
    end.

-spec stop(atom()) -> ok.
stop(Name) ->
    case whereis(Name) of
        undefined -> ok;
        Pid ->
            exit(Pid, shutdown),
            eventually(fun() -> whereis(Name) =:= undefined end, 500),
            ok
    end.

-spec restore_env(atom(), atom(), undefined | {ok, term()}) -> ok.
restore_env(Application, Key, undefined) -> application:unset_env(Application, Key);
restore_env(Application, Key, {ok, Value}) -> application:set_env(Application, Key, Value).

-spec core_config() -> map().
core_config() -> #{<<"world">> => #{<<"default_world_id">> => 1,
    <<"default_world_name">> => <<"test-world">>, <<"width">> => 64,
    <<"height">> => 64, <<"partition_width">> => 32, <<"partition_height">> => 32,
    <<"max_view_radius">> => 16, <<"spawn_margin">> => 2, <<"spawn_spacing">> => 4,
    <<"territory_radius">> => 1, <<"terrain">> => #{<<"seed">> => 42,
        <<"distribution">> => #{<<"plain">> => 70, <<"forest">> => 20,
            <<"mountain">> => 7, <<"water">> => 3},
        <<"rules">> => #{<<"plain">> => #{<<"passable">> => true,
                <<"move_cost">> => 1},
            <<"forest">> => #{<<"passable">> => true, <<"move_cost">> => 2},
            <<"mountain">> => #{<<"passable">> => false, <<"move_cost">> => 0},
            <<"water">> => #{<<"passable">> => false, <<"move_cost">> => 0}}}}}.

world() ->
    #{world_id => 1, world_name => <<"test-world">>, width => 64, height => 64,
        partition_width => 32, partition_height => 32, max_view_radius => 16,
        spawn_margin => 2, spawn_spacing => 4, territory_radius => 1,
        terrain_seed => 42,
        terrain_distribution => #{<<"plain">> => 70, <<"forest">> => 20,
            <<"mountain">> => 7, <<"water">> => 3},
        terrain_rules => #{
            <<"plain">> => #{<<"passable">> => true, <<"move_cost">> => 1},
            <<"forest">> => #{<<"passable">> => true, <<"move_cost">> => 2},
            <<"mountain">> => #{<<"passable">> => false, <<"move_cost">> => 0},
            <<"water">> => #{<<"passable">> => false, <<"move_cost">> => 0}}}.
