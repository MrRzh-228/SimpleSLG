-module(slg_world_status_repository).

%% @doc 世界只读状态查询仓库。所有查询都同时匹配认证 player_id 与稳定实体 ID，
%% 不依赖 Partition PID、lease owner 或 Redis 路由；MySQL 返回的行才是客户端可见权威状态。
-export([world_building/2, march/2, task/2]).

-spec world_building(pos_integer(), pos_integer()) -> {ok, map()} | {error, map()}.
world_building(PlayerId, BuildingId) when is_integer(PlayerId), PlayerId > 0,
        is_integer(BuildingId), BuildingId > 0 ->
    Sql = <<"SELECT id, world_id, player_id, x, y, building_type, state, task_id, "
        "CAST(UNIX_TIMESTAMP(started_at) AS UNSIGNED), "
        "CAST(UNIX_TIMESTAMP(finish_at) AS UNSIGNED), version "
        "FROM world_buildings WHERE id = ? AND player_id = ?">>,
    case slg_store_api:query(Sql, [BuildingId, PlayerId]) of
        {ok, _Columns, [[Id, WorldId, PlayerId, X, Y, Type, State, TaskId,
                StartedAt, FinishAt, Version]]} ->
            {ok, #{building_id => integer(Id), world_id => integer(WorldId),
                player_id => PlayerId, x => integer(X), y => integer(Y),
                building_type => binary(Type), state => binary(State),
                task_id => binary(TaskId), started_at => integer(StartedAt),
                finish_at => integer(FinishAt), version => integer(Version)}};
        {ok, _Columns, []} -> not_found(world_building_not_found);
        {error, Error} -> {error, slg_world_error:from_store(Error)};
        _ -> {error, slg_world_error:new(internal, world_building_query_failed, true)}
    end;
world_building(_PlayerId, _BuildingId) ->
    {error, slg_world_error:new(validation, invalid_world_building_query)}.

-spec march(pos_integer(), pos_integer()) -> {ok, map()} | {error, map()}.
march(PlayerId, MarchId) when is_integer(PlayerId), PlayerId > 0,
        is_integer(MarchId), MarchId > 0 ->
    Sql = <<"SELECT id, troop_id, world_id, state, CAST(path AS CHAR), path_cost, "
        "CAST(UNIX_TIMESTAMP(started_at) AS UNSIGNED), "
        "CAST(UNIX_TIMESTAMP(arrive_at) AS UNSIGNED), arrival_task_id, version "
        "FROM marches WHERE id = ? AND player_id = ?">>,
    case slg_store_api:query(Sql, [MarchId, PlayerId]) of
        {ok, _Columns, [[Id, TroopId, WorldId, State, PathJson, PathCost,
                StartedAt, ArriveAt, ArrivalTaskId, Version]]} ->
            case decode_path(PathJson) of
                {ok, Path} -> {ok, #{march_id => integer(Id), troop_id => integer(TroopId),
                    world_id => integer(WorldId), state => binary(State), path => Path,
                    path_cost => integer(PathCost), started_at => integer(StartedAt),
                    arrive_at => integer(ArriveAt), arrival_task_id => binary(ArrivalTaskId),
                    version => integer(Version)}};
                error -> {error, slg_world_error:new(internal, invalid_march_path)}
            end;
        {ok, _Columns, []} -> not_found(march_not_found);
        {error, Error} -> {error, slg_world_error:from_store(Error)};
        _ -> {error, slg_world_error:new(internal, march_query_failed, true)}
    end;
march(_PlayerId, _MarchId) ->
    {error, slg_world_error:new(validation, invalid_march_query)}.

-spec task(pos_integer(), binary()) -> {ok, map()} | {error, map()}.
task(PlayerId, TaskId) when is_integer(PlayerId), PlayerId > 0,
        is_binary(TaskId), byte_size(TaskId) >= 8, byte_size(TaskId) =< 64 ->
    %% task 本身没有 actor_id；通过所属 world aggregate 反查 player_id，避免稳定 task_id
    %% 成为跨玩家枚举入口。city_building task 仍由 player snapshot 暴露，不在此越界聚合。
    Sql = <<"SELECT t.task_id, t.task_type, t.aggregate_type, t.aggregate_id, t.status, "
        "CAST(UNIX_TIMESTAMP(t.deadline) AS UNSIGNED), t.attempts, t.max_attempts, "
        "COALESCE(CAST(UNIX_TIMESTAMP(t.completed_at) AS UNSIGNED), 0) "
        "FROM tasks t "
        "LEFT JOIN world_buildings wb ON t.aggregate_type = 'world_building' "
        "AND wb.id = t.aggregate_id "
        "LEFT JOIN marches m ON t.aggregate_type = 'march' AND m.id = t.aggregate_id "
        "WHERE t.task_id = ? AND ((wb.player_id = ?) OR (m.player_id = ?))">>,
    case slg_store_api:query(Sql, [TaskId, PlayerId, PlayerId]) of
        {ok, _Columns, [[Id, Type, AggregateType, AggregateId, Status, Deadline,
                Attempts, MaxAttempts, CompletedAt]]} ->
            {ok, #{task_id => binary(Id), task_type => binary(Type),
                aggregate_type => binary(AggregateType), aggregate_id => integer(AggregateId),
                status => binary(Status), deadline => integer(Deadline),
                attempts => integer(Attempts), max_attempts => integer(MaxAttempts),
                completed_at => integer(CompletedAt)}};
        {ok, _Columns, []} -> not_found(world_task_not_found);
        {error, Error} -> {error, slg_world_error:from_store(Error)};
        _ -> {error, slg_world_error:new(internal, world_task_query_failed, true)}
    end;
task(_PlayerId, _TaskId) ->
    {error, slg_world_error:new(validation, invalid_world_task_query)}.

-spec decode_path(term()) -> {ok, [map()]} | error.
decode_path(Value) ->
    try json:decode(binary(Value)) of
        Points when is_list(Points) ->
            {ok, [#{x => integer(maps:get(<<"x">>, Point)),
                y => integer(maps:get(<<"y">>, Point))} || Point <- Points]};
        _ -> error
    catch _:_ -> error
    end.

-spec not_found(atom()) -> {error, map()}.
not_found(Code) -> {error, slg_world_error:new(forbidden, Code)}.

-spec binary(term()) -> binary().
binary(Value) when is_binary(Value) -> Value;
binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).

-spec integer(term()) -> non_neg_integer().
integer(Value) when is_integer(Value), Value >= 0 -> Value;
integer(Value) when is_binary(Value) -> binary_to_integer(Value).
