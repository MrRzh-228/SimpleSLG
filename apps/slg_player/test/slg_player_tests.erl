-module(slg_player_tests).

-include_lib("eunit/include/eunit.hrl").

building_upgrade_plan_test() ->
    ok = load_game_config(),
    {ok, Plan} = slg_player_building:upgrade_plan(#{building_type => <<"wood_field">>, level => 1}),
    ?assertEqual(2, maps:get(target_level, Plan)),
    ?assertEqual(60, maps:get(duration_seconds, Plan)),
    ?assertEqual(#{<<"wood">> => 100}, maps:get(cost, Plan)).

building_max_level_test() ->
    ok = load_game_config(),
    ?assertEqual({error, building_max_level},
        slg_player_building:upgrade_plan(#{building_type => <<"wood_field">>, level => 20})).

building_completion_keeps_newer_cached_upgrade_test() ->
    Newer = #{building_id => 11, level => 2, state => <<"upgrading">>, version => 4,
        task_id => <<"next-task">>, finish_at => 200},
    Completion = #{building_id => 11, level => 2, version => 3},
    ?assertEqual([Newer], slg_player_building:merge_completion(Completion, [Newer])).

building_completion_advances_older_cache_test() ->
    Older = #{building_id => 11, level => 1, state => <<"upgrading">>, version => 2,
        task_id => <<"current-task">>, finish_at => 100},
    Completion = #{building_id => 11, level => 2, version => 3},
    [Merged] = slg_player_building:merge_completion(Completion, [Older]),
    ?assertMatch(#{level := 2, state := <<"idle">>, version := 3,
        task_id := <<>>, finish_at := 0}, Merged).

spawn_coordinate_test() ->
    World = #{width => 256, height => 256, spawn_margin => 2, spawn_spacing => 4},
    ?assertEqual({ok, {2, 2}}, slg_player_spawn:coordinate(1, World)),
    ?assertEqual({ok, {6, 2}}, slg_player_spawn:coordinate(2, World)),
    ?assertEqual({ok, {2, 6}}, slg_player_spawn:coordinate(64, World)),
    ?assertEqual({ok, {250, 250}}, slg_player_spawn:coordinate(3969, World)),
    ?assertEqual({error, world_full}, slg_player_spawn:coordinate(3970, World)).

rendezvous_route_is_stable_test() ->
    Nodes = ['logic-b@test', 'logic-a@test'],
    {ok, Selected} = slg_gateway_player_client:route_node(42, Nodes),
    ?assertEqual({ok, Selected}, slg_gateway_player_client:route_node(42,
        lists:reverse(Nodes))).

session_owner_incarnation_is_unique_test() ->
    ok = slg_player_config:init_owner_instance_id(),
    InstanceId = slg_player_config:owner_instance_id(),
    OwnerA = slg_player_config:new_session_owner_id(),
    OwnerB = slg_player_config:new_session_owner_id(),
    ?assertNotEqual(OwnerA, OwnerB),
    Prefix = <<InstanceId/binary, $:>>,
    ?assertEqual({0, byte_size(Prefix)}, binary:match(OwnerA, Prefix)),
    ?assert(byte_size(OwnerA) =< 255).

resource_settlement_test() ->
    Resource = resource(100, 200, 3),
    ?assertMatch({ok, #{amount := 130}}, slg_player_resource:settle(Resource, 10)),
    ?assertMatch({ok, #{amount := 100}}, slg_player_resource:settle(Resource, 0)),
    ?assertMatch({ok, #{amount := 100}}, slg_player_resource:settle(Resource, -10)).

resource_settlement_caps_amount_test() ->
    ?assertMatch({ok, #{amount := 200}},
        slg_player_resource:settle(resource(195, 200, 3), 10)),
    ?assertMatch({ok, #{amount := 0}},
        slg_player_resource:settle(resource(0, 0, 100), 100)).

resource_consumption_test() ->
    Resources = [resource(100, 200, 3),
        (resource(80, 200, 1))#{resource_type := <<"stone">>}],
    {ok, [#{amount := 70}, #{amount := 60}]} =
        slg_player_resource:consume(Resources, #{<<"wood">> => 30, <<"stone">> => 20}),
    ?assertEqual({error, insufficient_resources},
        slg_player_resource:consume(Resources, #{<<"wood">> => 101})),
    ?assertEqual({error, invalid_resource_cost},
        slg_player_resource:consume(Resources, #{<<"gold">> => 1})),
    ?assertEqual({error, invalid_resource_cost},
        slg_player_resource:consume(Resources, #{<<"wood">> => -1})),
    ?assertEqual({error, invalid_resource_cost},
        slg_player_resource:consume([#{amount => 10}], #{<<"wood">> => 1})),
    ?assertEqual({error, invalid_resource_cost},
        slg_player_resource:consume([resource(10, 20, 1), resource(10, 20, 1)],
            #{<<"wood">> => 1})).

-spec resource(non_neg_integer(), non_neg_integer(), non_neg_integer()) -> map().
resource(Amount, Capacity, Rate) -> #{resource_type => <<"wood">>, amount => Amount,
    capacity => Capacity, rate_per_second => Rate, version => 1}.

-spec load_game_config() -> ok.
load_game_config() ->
    %% EUnit 不一定启动 slg_core application，故从 rebar3 工作区的版本化源文件加载。
    Path = filename:join(["apps", "slg_core", "priv", "game.v1.json"]),
    {ok, Config} = slg_core_config:load(Path),
    slg_core_config:put(Config).
