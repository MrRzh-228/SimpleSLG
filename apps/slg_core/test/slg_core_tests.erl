-module(slg_core_tests).

-include_lib("eunit/include/eunit.hrl").

-export([utc_seconds/0]).

production_secret_contract_is_role_scoped_test() ->
    ?assertEqual([], slg_core_runtime_config:required_secrets(gateway)),
    ?assertEqual(["SLG_MYSQL_PASSWORD", "SLG_REDIS_PASSWORD", "SLG_JWT_SECRET"],
        slg_core_runtime_config:required_secrets(logic)),
    ?assertEqual(["SLG_MYSQL_PASSWORD", "SLG_REDIS_PASSWORD"],
        slg_core_runtime_config:required_secrets(scheduler)),
    ?assertEqual(["SLG_MYSQL_PASSWORD"],
        slg_core_runtime_config:required_secrets(migrate)),
    ?assertEqual("slg_migrate", slg_core_runtime_config:expected_mysql_user(migrate)),
    ?assertEqual("slg_app", slg_core_runtime_config:expected_mysql_user(world)).

production_secret_contract_rejects_weak_and_placeholders_test() ->
    ?assertEqual({error, weak}, slg_core_runtime_config:validate_secret("too-short")),
    ?assertEqual({error, placeholder}, slg_core_runtime_config:validate_secret(
        "replace-this-development-secret-000000000000")),
    ?assertEqual(ok, slg_core_runtime_config:validate_secret(
        "f3BqN8_uC6pR2wX9-vL4aM7zK5tD1sH0")),
    %% 验证函数只返回分类，禁止把原值带入错误项。
    ?assertNot(lists:member("too-short", tuple_to_list(
        slg_core_runtime_config:validate_secret("too-short")))).

valid_game_config_test() ->
    Config = valid_config(),
    ?assertEqual(ok, slg_core_config:validate(Config)).

legacy_v1_config_fixture_test() ->
    Path = filename:join([workspace_root(), "apps", "slg_core", "test", "fixtures",
        "game.v1.legacy.json"]),
    {ok, Config} = slg_core_config:load(Path),
    World = maps:get(<<"world">>, Config),
    ?assertEqual(16, maps:get(<<"max_view_radius">>, World)),
    ?assertMatch(#{<<"seed">> := 0, <<"rules">> := _},
        maps:get(<<"terrain">>, World)),
    ?assertMatch(#{<<"fort">> := #{<<"duration_seconds">> := 120}},
        maps:get(<<"world_buildings">>, Config)).

invalid_partition_config_test() ->
    Config0 = valid_config(),
    World = maps:get(<<"world">>, Config0),
    Config = Config0#{<<"world">> := World#{<<"width">> := 250}},
    ?assertMatch({error, [#{reason := not_divisor}]}, slg_core_config:validate(Config)).

invalid_registration_config_test() ->
    Config0 = valid_config(),
    World = maps:get(<<"world">>, Config0),
    Config = Config0#{<<"world">> := World#{<<"spawn_spacing">> := 2}},
    ?assertMatch({error, [#{reason := overlaps_initial_territory}]},
        slg_core_config:validate(Config)).

world_building_config_rejects_non_3x3_territory_and_unknown_cost_test() ->
    Config0 = valid_config(),
    World0 = maps:get(<<"world">>, Config0),
    ?assertMatch({error, [#{path := [<<"world">>, <<"territory_radius">>]}]},
        slg_core_config:validate(Config0#{<<"world">> :=
            World0#{<<"territory_radius">> := 2}})),
    Buildings0 = maps:get(<<"world_buildings">>, Config0),
    Fort0 = maps:get(<<"fort">>, Buildings0),
    Config = Config0#{<<"world_buildings">> := Buildings0#{<<"fort">> :=
        Fort0#{<<"cost">> := #{<<"gold">> => 1}}}},
    ?assertMatch({error, [#{path := [<<"world_buildings">>],
            reason := invalid_world_buildings}]}, slg_core_config:validate(Config)).

invalid_terrain_config_test() ->
    Config0 = valid_config(),
    World0 = maps:get(<<"world">>, Config0),
    Terrain0 = maps:get(<<"terrain">>, World0),
    Distribution0 = maps:get(<<"distribution">>, Terrain0),
    Terrain = Terrain0#{<<"distribution">> := Distribution0#{<<"plain">> := 69}},
    Config = Config0#{<<"world">> := World0#{<<"terrain">> := Terrain}},
    ?assertMatch({error, [#{reason := invalid_terrain}]},
        slg_core_config:validate(Config)).

task_bus_uses_one_total_deadline_test() ->
    Pg = ensure_test_pg(), TaskType = <<"test.total.deadline.v1">>,
    Handlers = [spawn(fun stuck_task_handler/0) || _ <- lists:seq(1, 32)],
    try
        lists:foreach(fun(Pid) -> ok = slg_core_task_bus:subscribe(TaskType, Pid) end,
            Handlers),
        Started = erlang:monotonic_time(millisecond),
        {error, timeout} = slg_core_task_bus:dispatch(
            #{task_id => <<"deadline-task">>, task_type => TaskType, attempts => 1}, 96),
        Elapsed = erlang:monotonic_time(millisecond) - Started,
        ?assert(Elapsed < 500)
    after
        lists:foreach(fun(Pid) -> exit(Pid, kill) end, Handlers), stop_test_pg(Pg)
    end.

task_bus_rotates_window_by_attempt_test() ->
    Pg = ensure_test_pg(), TaskType = <<"test.rotating.window.v1">>, Parent = self(),
    Handlers = [spawn(fun() -> rotating_task_handler(Parent, {retry, not_owner}) end)
        || _ <- lists:seq(1, 64)],
    TaskId = <<"rotating-task">>,
    try
        lists:foreach(fun(Pid) -> ok = slg_core_task_bus:subscribe(TaskType, Pid) end,
            Handlers),
        #{max_supported_members := 320, healthy := true} = slg_core_task_bus:health(),
        Members = slg_core_task_bus:members(TaskType),
        Base = erlang:phash2(TaskId, length(Members)),
        Rotated = lists:nthtail(Base, Members) ++ lists:sublist(Members, Base),
        Owner = lists:nth(33, Rotated),
        Owner ! {set_response, accepted},
        {error, not_owner} = slg_core_task_bus:dispatch(
            #{task_id => TaskId, task_type => TaskType, attempts => 1}, 500),
        {ok, Owner} = slg_core_task_bus:dispatch(
            #{task_id => TaskId, task_type => TaskType, attempts => 2}, 500)
    after
        lists:foreach(fun(Pid) -> exit(Pid, kill) end, Handlers), stop_test_pg(Pg)
    end.

delivery_bus_uses_one_total_deadline_test() ->
    Pg = ensure_test_pg(),
    Handlers = [spawn(fun stuck_delivery_handler/0) || _ <- lists:seq(1, 32)],
    try
        lists:foreach(fun(Pid) -> ok = slg_core_delivery_bus:subscribe(Pid) end, Handlers),
        Started = erlang:monotonic_time(millisecond),
        {error, timeout} = slg_core_delivery_bus:dispatch(
            #{delivery_id => 1001, attempts => 1}, 96),
        Elapsed = erlang:monotonic_time(millisecond) - Started,
        ?assert(Elapsed < 500)
    after
        lists:foreach(fun(Pid) -> exit(Pid, kill) end, Handlers), stop_test_pg(Pg)
    end.

delivery_bus_rotates_bounded_window_test() ->
    Pg = ensure_test_pg(), Parent = self(),
    Handlers = [spawn(fun() -> delivery_handler(Parent, {retry, busy}) end)
        || _ <- lists:seq(1, 64)],
    DeliveryId = 1002,
    try
        lists:foreach(fun(Pid) -> ok = slg_core_delivery_bus:subscribe(Pid) end, Handlers),
        #{max_supported_members := 320, delivery_window_size := 32, healthy := true} =
            slg_core_delivery_bus:health(),
        Members = slg_core_delivery_bus:members(),
        Base = erlang:phash2(DeliveryId, length(Members)),
        Rotated = lists:nthtail(Base, Members) ++ lists:sublist(Members, Base),
        Owner = lists:nth(33, Rotated),
        Owner ! {set_response, accepted},
        {error, busy} = slg_core_delivery_bus:dispatch(
            #{delivery_id => DeliveryId, attempts => 1}, 500),
        {ok, Owner} = slg_core_delivery_bus:dispatch(
            #{delivery_id => DeliveryId, attempts => 2}, 500)
    after
        lists:foreach(fun(Pid) -> exit(Pid, kill) end, Handlers), stop_test_pg(Pg)
    end.

delivery_bus_fails_closed_over_capacity_test() ->
    Pg = ensure_test_pg(), Handlers = [spawn(fun stuck_delivery_handler/0)
        || _ <- lists:seq(1, 321)],
    try
        lists:foreach(fun(Pid) -> ok = pg:join(slg_core_pg,
            {slg_core, delivery_handlers, v1}, Pid) end, Handlers),
        #{members := 321, healthy := false} = slg_core_delivery_bus:health(),
        ?assertEqual({error, handler_capacity_exceeded},
            slg_core_delivery_bus:dispatch(#{delivery_id => 1003}, 100))
    after
        lists:foreach(fun(Pid) -> exit(Pid, kill) end, Handlers), stop_test_pg(Pg)
    end.

max_view_radius_protocol_boundary_test() ->
    Config0 = valid_config(),
    World0 = maps:get(<<"world">>, Config0),
    ?assertEqual(ok, slg_core_config:validate(
        Config0#{<<"world">> := World0#{<<"max_view_radius">> := 17}})),
    ?assertMatch({error, [#{path := [<<"world">>, <<"max_view_radius">>],
            reason := exceeds_protocol_size_limit}]},
        slg_core_config:validate(
            Config0#{<<"world">> := World0#{<<"max_view_radius">> := 18}})).

parse_seed_nodes_test() ->
    ?assertEqual(
        ['gateway@host', 'world@host'],
        slg_core_cluster:parse_seed_nodes(" world@host,gateway@host,world@host ")
    ),
    ?assertEqual([], slg_core_cluster:parse_seed_nodes(false)),
    ?assertEqual([], slg_core_cluster:parse_seed_nodes("invalid" )).

bounded_probe_selection_test() ->
    Seeds = ['self@host', 'connected@host', 'busy@host', 'first@host', 'second@host'],
    ?assertEqual(
        ['first@host', 'second@host'],
        slg_core_cluster:select_probe_seeds(
            Seeds,
            'self@host',
            ['connected@host'],
            ['busy@host'],
            2
        )
    ),
    ?assertEqual(
        [],
        slg_core_cluster:select_probe_seeds(Seeds, 'self@host', [], [], 0)
    ).

parse_applications_test() ->
    ?assertEqual(
        [slg_account, slg_player],
        slg_core_boot:parse_applications("slg_account, slg_player")
    ).

health_test() ->
    Health = slg_core_api:health(),
    ?assertEqual(up, maps:get(status, Health)),
    ?assertEqual(node(), maps:get(node, Health)).

replaceable_clock_test() ->
    Previous = application:get_env(slg_core, clock_module),
    ok = application:set_env(slg_core, clock_module, ?MODULE),
    try ?assertEqual(1700000000, slg_core_api:utc_seconds())
    after restore_env(slg_core, clock_module, Previous)
    end.

-spec utc_seconds() -> non_neg_integer().
utc_seconds() -> 1700000000.

service_registry_test() ->
    ok = ensure_loaded(slg_core),
    Previous = application:get_env(slg_core, game_config_file),
    ok = application:set_env(slg_core, game_config_file, game_config_path()),
    try
        {ok, Started} = application:ensure_all_started(slg_core),
        Service = slg_core_test_service,
        ok = slg_core_api:join_service(Service, self()),
        try ?assert(lists:member(node(), slg_core_api:service_nodes(Service)))
        after
            ok = slg_core_api:leave_service(Service, self()),
            lists:foreach(fun application:stop/1, lists:reverse(Started))
        end
    after
        restore_env(slg_core, game_config_file, Previous)
    end.

-spec ensure_loaded(atom()) -> ok.
ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

-spec game_config_path() -> file:filename_all().
game_config_path() ->
    filename:join([workspace_root(),
        "apps", "slg_core", "priv", "game.v1.json"]).

-spec workspace_root() -> file:filename_all().
workspace_root() ->
    find_workspace_root(filename:dirname(code:which(?MODULE))).

-spec find_workspace_root(file:filename_all()) -> file:filename_all().
find_workspace_root(Directory) ->
    case filelib:is_regular(filename:join(Directory, "rebar.config")) of
        true -> Directory;
        false -> find_workspace_root(filename:dirname(Directory))
    end.

ensure_test_pg() ->
    case whereis(slg_core_pg) of
        undefined ->
            {ok, Pid} = pg:start_link(slg_core_pg), unlink(Pid), {owned, Pid};
        Pid -> {shared, Pid}
    end.

stop_test_pg({owned, Pid}) -> exit(Pid, shutdown);
stop_test_pg({shared, _Pid}) -> ok.

stuck_task_handler() ->
    receive
        {'$gen_call', _From, {slg_task_delivery, _Task}} -> stuck_task_handler()
    end.

rotating_task_handler(Parent, Response) ->
    receive
        {set_response, NewResponse} -> rotating_task_handler(Parent, NewResponse);
        {'$gen_call', From, {slg_task_delivery, Task}} ->
            Parent ! {task_delivery, self(), Task},
            gen_server:reply(From, Response),
            rotating_task_handler(Parent, Response)
    end.

stuck_delivery_handler() ->
    receive
        {'$gen_call', _From, {slg_ws_delivery, _Delivery}} -> stuck_delivery_handler()
    end.

delivery_handler(Parent, Response) ->
    receive
        {set_response, NewResponse} -> delivery_handler(Parent, NewResponse);
        {'$gen_call', From, {slg_ws_delivery, Delivery}} ->
            Parent ! {ws_delivery, self(), Delivery},
            gen_server:reply(From, Response),
            delivery_handler(Parent, Response)
    end.

-spec restore_env(atom(), atom(), undefined | {ok, term()}) -> ok.
restore_env(Application, Key, undefined) -> application:unset_env(Application, Key);
restore_env(Application, Key, {ok, Value}) -> application:set_env(Application, Key, Value).

-spec valid_config() -> map().
valid_config() -> #{
    <<"schema_version">> => 1,
    <<"game_version">> => <<"test">>,
    <<"world">> => #{<<"default_world_id">> => 1,
        <<"default_world_name">> => <<"test-world">>, <<"width">> => 256,
        <<"height">> => 256, <<"partition_width">> => 32,
        <<"partition_height">> => 32, <<"max_view_radius">> => 16,
        <<"spawn_margin">> => 2, <<"spawn_spacing">> => 4,
        <<"territory_radius">> => 1,
        <<"terrain">> => #{<<"seed">> => 1,
            <<"distribution">> => #{<<"plain">> => 70, <<"forest">> => 20,
                <<"mountain">> => 7, <<"water">> => 3},
            <<"rules">> => #{
                <<"plain">> => #{<<"passable">> => true, <<"move_cost">> => 1},
                <<"forest">> => #{<<"passable">> => true, <<"move_cost">> => 2},
                <<"mountain">> => #{<<"passable">> => false, <<"move_cost">> => 0},
                <<"water">> => #{<<"passable">> => false, <<"move_cost">> => 0}}}},
    <<"resources">> => #{<<"types">> => [<<"wood">>, <<"stone">>],
        <<"initial">> => #{
            <<"wood">> => #{<<"amount">> => 1, <<"capacity">> => 10,
                <<"rate_per_second">> => 1},
            <<"stone">> => #{<<"amount">> => 1, <<"capacity">> => 10,
                <<"rate_per_second">> => 1}}},
    <<"registration">> => #{<<"city_name">> => <<"city">>,
        <<"initial_troop_units">> => 10,
        <<"buildings">> => [#{<<"slot">> => 1, <<"type">> => <<"warehouse">>,
            <<"level">> => 1}]},
    <<"building_upgrades">> => #{<<"max_level">> => 20,
        <<"rules">> => #{<<"warehouse">> => #{<<"duration_seconds">> => 60,
            <<"cost">> => #{<<"wood">> => 1}, <<"rate_delta">> => #{},
            <<"capacity_delta">> => #{<<"wood">> => 1}}}},
    <<"world_buildings">> => #{<<"fort">> => #{<<"duration_seconds">> => 120,
        <<"cost">> => #{<<"wood">> => 2, <<"stone">> => 2}}}
}.
