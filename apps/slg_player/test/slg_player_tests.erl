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
