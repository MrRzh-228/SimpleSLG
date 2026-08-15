-module(slg_gateway_world_test_client).

-export([get_map_view/4, start_world_build/2, start_march/2,
    get_world_building_status/2, get_march_status/2, get_task_status/2]).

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

get_world_building_status(PlayerId, BuildingId) ->
    {ok, #{building_id => BuildingId, world_id => 1, player_id => PlayerId,
        x => 3, y => 2, building_type => <<"fort">>, state => <<"completed">>,
        task_id => <<"world-task-0001">>, started_at => 1, finish_at => 2, version => 2}}.

get_march_status(_PlayerId, MarchId) ->
    {ok, #{march_id => MarchId, troop_id => 8, world_id => 1,
        state => <<"completed">>, path => [#{x => 31, y => 2}, #{x => 32, y => 2}],
        path_cost => 1, started_at => 1, arrive_at => 2,
        arrival_task_id => <<"arrival-task">>, version => 3}}.

get_task_status(_PlayerId, TaskId) ->
    {ok, #{task_id => TaskId, task_type => <<"world.fort.complete.v1">>,
        aggregate_type => <<"world_building">>, aggregate_id => 11,
        status => <<"succeeded">>, deadline => 2, attempts => 1,
        max_attempts => 10, completed_at => 3}}.
