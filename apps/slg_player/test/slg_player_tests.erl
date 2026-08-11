-module(slg_player_tests).

-include_lib("eunit/include/eunit.hrl").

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
