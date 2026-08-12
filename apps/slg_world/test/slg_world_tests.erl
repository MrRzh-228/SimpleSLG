-module(slg_world_tests).

-include_lib("eunit/include/eunit.hrl").

-export([start_link/4, bootstrap_test_worker_init/5]).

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
