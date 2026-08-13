-module(slg_gateway_world_test_client).

-export([get_map_view/4, start_world_build/2, start_march/2]).

-spec get_map_view(pos_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer()) ->
    {ok, map()} | no_return().
get_map_view(_WorldId, _X, _Y, 99) -> exit(noconnection);
get_map_view(WorldId, X, Y, _Radius) ->
    {ok, Controller} = application:get_env(slg_gateway, world_test_controller),
    Controller ! {world_test_started, self()},
    receive {release_world_test, Result} -> Result
    after 2000 ->
        {ok, #{world_id => WorldId, center_x => X, center_y => Y,
            min_x => X, min_y => Y, max_x => X, max_y => Y, tiles => []}}
    end.

-spec start_world_build(pos_integer(), map()) -> {ok, map()}.
start_world_build(PlayerId, Command) ->
    {ok, Controller} = application:get_env(slg_gateway, world_test_controller),
    Controller ! {world_test_started, self()},
    receive {release_world_test, Result} -> Result
    after 2000 ->
        {ok, #{building => #{building_id => 1, world_id => maps:get(world_id, Command),
            player_id => PlayerId, x => maps:get(x, Command), y => maps:get(y, Command),
            building_type => <<"fort">>, state => <<"constructing">>,
            task_id => <<"task-test-0001">>, started_at => 1, finish_at => 2, version => 1},
            resources => []}}
    end.

start_march(_PlayerId, Command) ->
    case persistent_term:get({?MODULE, march_result}, undefined) of
        undefined -> {ok, #{march_id => 42, troop_id => maps:get(troop_id, Command),
            world_id => maps:get(world_id, Command), state => <<"marching">>,
            path => [#{x => maps:get(start_x, Command), y => maps:get(start_y, Command)},
                #{x => maps:get(target_x, Command), y => maps:get(target_y, Command)}],
            path_cost => 1, started_at => 1, arrive_at => 2,
            arrival_task_id => <<"arrival-task">>, version => 1}};
        Result -> Result
    end.
