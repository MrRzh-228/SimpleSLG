-module(slg_world_build_repository).

%% @doc 世界要塞 MySQL 权威事务。开始与完成的最后一条领域 DML 都直接 JOIN
%% partition_leases，并以数据库 UTC 时间重验 owner/epoch/lease，先验检查只用于快速失败。
-export([start_fort/6, complete_fort/5, map_buildings_in_rect/5]).

%% @doc 视野中的要塞占用直接从 MySQL 读取。它是已提交的权威事实，不依赖可重建的
%% Partition ETS 投影或写 lease；调用方已通过地图边界校验，使矩形行数有视野面积上界。
-spec map_buildings_in_rect(pos_integer(), non_neg_integer(), non_neg_integer(),
    non_neg_integer(), non_neg_integer()) -> {ok, [map()]} | {error, map()}.
map_buildings_in_rect(WorldId, MinX, MinY, MaxX, MaxY)
        when is_integer(WorldId), WorldId > 0,
            is_integer(MinX), MinX >= 0, is_integer(MinY), MinY >= 0,
            is_integer(MaxX), MaxX >= MinX, is_integer(MaxY), MaxY >= MinY ->
    Sql = <<"SELECT id, player_id, x, y, building_type, state, "
        "CAST(UNIX_TIMESTAMP(finish_at) AS UNSIGNED) FROM world_buildings "
        "WHERE world_id = ? AND x BETWEEN ? AND ? AND y BETWEEN ? AND ?">>,
    case slg_store_api:query(Sql, [WorldId, MinX, MaxX, MinY, MaxY]) of
        {ok, _Columns, Rows} -> {ok, [map_building(Row) || Row <- Rows]};
        {error, Error} -> {error, slg_world_error:from_store(Error)};
        _ -> {error, slg_world_error:new(internal, map_buildings_query_failed, true)}
    end;
map_buildings_in_rect(_WorldId, _MinX, _MinY, _MaxX, _MaxY) ->
    {error, slg_world_error:new(validation, invalid_map_buildings_bounds)}.

-spec start_fort(pos_integer(), binary(), pos_integer(), map(), non_neg_integer(), map()) ->
    {ok, map()} | {error, map()}.
start_fort(PlayerId, OwnerId, Epoch,
        #{command_id := CommandId, correlation_id := CorrelationId,
            world_id := WorldId, x := X, y := Y, building_type := <<"fort">>}, Now, Plan)
        when is_integer(PlayerId), PlayerId > 0, is_binary(OwnerId), byte_size(OwnerId) > 0,
        is_integer(Epoch), Epoch > 0, is_binary(CommandId), is_binary(CorrelationId),
        is_integer(WorldId), WorldId > 0, is_integer(X), X >= 0, is_integer(Y), Y >= 0,
        is_integer(Now), Now >= 0, is_map(Plan) ->
    TaskId = slg_world_fort:task_id(),
    BuildingId = building_id(CommandId),
    normalize(slg_store_api:transaction(fun(Tx) ->
        start_tx(Tx, PlayerId, OwnerId, Epoch, CommandId, CorrelationId,
            WorldId, X, Y, Now, Plan, TaskId, BuildingId)
    end), world_build_failed);
start_fort(_PlayerId, _OwnerId, _Epoch, _Command, _Now, _Plan) ->
    {error, slg_world_error:new(validation, invalid_world_build_command)}.

-spec complete_fort(binary(), binary(), binary(), pos_integer(), pos_integer()) ->
    {ok, map()} | {error, map()}.
complete_fort(TaskId, SchedulerOwnerId, PartitionOwnerId, Epoch, BuildingId)
        when is_binary(TaskId), is_binary(SchedulerOwnerId), is_binary(PartitionOwnerId),
        is_integer(Epoch), Epoch > 0, is_integer(BuildingId), BuildingId > 0 ->
    normalize(slg_store_api:transaction(fun(Tx) ->
        complete_tx(Tx, TaskId, SchedulerOwnerId, PartitionOwnerId, Epoch, BuildingId)
    end), world_build_completion_failed);
complete_fort(_TaskId, _SchedulerOwnerId, _PartitionOwnerId, _Epoch, _BuildingId) ->
    {error, slg_world_error:new(validation, invalid_world_build_completion)}.

-spec start_tx(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), binary(), binary(),
    pos_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer(), map(), binary(),
    pos_integer()) -> {ok, map()} | {error, term()}.
start_tx(Tx, PlayerId, OwnerId, Epoch, CommandId, CorrelationId, WorldId, X, Y,
        Now, #{duration_seconds := Duration, cost := Cost}, TaskId, BuildingId) ->
    RequestHash = crypto:hash(sha256, <<"world.build.fort:", WorldId:64/unsigned-big,
        X:32/unsigned-big, Y:32/unsigned-big>>),
    InsertCommand = <<"INSERT INTO processed_commands "
        "(command_id, command_type, owner_id, request_hash, expires_at) "
        "VALUES (?, 'world.build.fort', ?, ?, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 7 DAY)) "
        "ON DUPLICATE KEY UPDATE command_id = VALUES(command_id)">>,
    case slg_store_api:query(Tx, InsertCommand, [CommandId, PlayerId, RequestHash]) of
        ok -> resolve_command(Tx, PlayerId, OwnerId, Epoch, CommandId, RequestHash,
            CorrelationId, WorldId, X, Y, Now, Duration, Cost, TaskId, BuildingId);
        {error, Reason} -> {error, Reason}
    end.

-spec resolve_command(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), binary(),
    binary(), binary(), pos_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer(),
    pos_integer(), map(), binary(), pos_integer()) -> {ok, map()} | {error, term()}.
resolve_command(Tx, PlayerId, OwnerId, Epoch, CommandId, RequestHash, CorrelationId,
        WorldId, X, Y, Now, Duration, Cost, TaskId, BuildingId) ->
    Sql = <<"SELECT command_type, owner_id, request_hash, CAST(result_payload AS CHAR) "
        "FROM processed_commands WHERE command_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [CommandId]) of
        {ok, _Columns, [[<<"world.build.fort">>, PlayerId, RequestHash, Result]]} ->
            case nullish(Result) of
                true -> create_fort(Tx, PlayerId, OwnerId, Epoch, CommandId, CorrelationId,
                    WorldId, X, Y, Now, Duration, Cost, TaskId, BuildingId);
                false -> decode_result(Result)
            end;
        {ok, _Columns, [_]} -> {error, slg_world_error:new(conflict, command_id_reused)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_world_error:new(internal, command_resolution_failed)}
    end.

-spec create_fort(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), binary(), binary(),
    pos_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer(), pos_integer(), map(),
    binary(), pos_integer()) -> {ok, map()} | {error, term()}.
create_fort(Tx, PlayerId, OwnerId, Epoch, CommandId, CorrelationId, WorldId, X, Y,
        Now, Duration, Cost, TaskId, BuildingId) ->
    World = slg_world_config:world(),
    case slg_world_map:partition_id(WorldId, X, Y, World) of
        {error, Code} -> {error, slg_world_error:new(validation, Code)};
        {ok, {WorldId, PX, PY} = PartitionId} ->
            case lock_city_and_tile(Tx, PlayerId, WorldId, X, Y) of
                {error, Reason} -> {error, Reason};
                {ok, #{player_id := RecipientPlayerId, city_x := CityX, city_y := CityY,
                        passable := Passable}} ->
                    case {slg_world_fort:validate_target(X, Y, CityX, CityY), Passable} of
                        {{error, Code}, _} -> {error, slg_world_error:new(forbidden, Code)};
                        {ok, false} -> {error, slg_world_error:new(validation, tile_not_buildable)};
                        {ok, true} -> prepare_fort(Tx, RecipientPlayerId, OwnerId, Epoch, CommandId,
                            CorrelationId, PartitionId, X, Y, Now, Duration, Cost,
                            TaskId, BuildingId, PX, PY)
                    end
            end
    end.

-spec lock_city_and_tile(slg_store_api:tx(), pos_integer(), pos_integer(), non_neg_integer(),
    non_neg_integer()) -> {ok, map()} | {error, term()}.
lock_city_and_tile(Tx, PlayerId, WorldId, X, Y) ->
    %% city 行既是主城坐标事实，也是同玩家世界建造队列的互斥锁；无建筑行时也不会出现 gap race。
    CitySql = <<"SELECT p.id, c.x, c.y FROM cities c JOIN players p ON p.id = c.player_id "
        "WHERE c.player_id = ? AND c.world_id = ? AND p.status = 1 FOR UPDATE">>,
    case slg_store_api:query(Tx, CitySql, [PlayerId, WorldId]) of
        {ok, _Columns, [[AuthoritativePlayerId, CityX, CityY]]} ->
            TileSql = <<"SELECT passable FROM tiles WHERE world_id = ? AND x = ? AND y = ? "
                "FOR UPDATE">>,
            case slg_store_api:query(Tx, TileSql, [WorldId, X, Y]) of
                {ok, _TileColumns, [[Passable]]} ->
                    QueueSql = <<"SELECT id FROM world_buildings WHERE player_id = ? "
                        "AND state = 'constructing' ORDER BY id FOR UPDATE">>,
                    case slg_store_api:query(Tx, QueueSql, [PlayerId]) of
                        {ok, _QueueColumns, []} -> {ok, #{player_id => AuthoritativePlayerId,
                            city_x => CityX, city_y => CityY, passable => Passable =:= 1}};
                        {ok, _QueueColumns, [_ | _]} ->
                            {error, slg_world_error:new(conflict, world_build_queue_busy, true)};
                        {error, Reason} -> {error, Reason}
                    end;
                {ok, _TileColumns, []} ->
                    {error, slg_world_error:new(validation, tile_not_found)};
                {error, Reason} -> {error, Reason}
            end;
        {ok, _Columns, []} -> {error, slg_world_error:new(forbidden, player_world_mismatch)};
        {error, Reason} -> {error, Reason}
    end.

-spec prepare_fort(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), binary(), binary(),
    slg_world_map:partition_id(), non_neg_integer(), non_neg_integer(), non_neg_integer(),
    pos_integer(), map(), binary(), pos_integer(), non_neg_integer(), non_neg_integer()) ->
    {ok, map()} | {error, term()}.
prepare_fort(Tx, PlayerId, OwnerId, Epoch, CommandId, CorrelationId,
        {WorldId, PX, PY}, X, Y, Now, Duration, Cost, TaskId, BuildingId, PX, PY) ->
    case load_resources(Tx, PlayerId) of
        {error, Reason} -> {error, Reason};
        {ok, Resources} ->
            case slg_world_fort:settle_and_consume(Resources, Cost, Now) of
                {error, insufficient_resources} ->
                    {error, slg_world_error:new(conflict, insufficient_resources, true)};
                {error, Code} -> {error, slg_world_error:new(internal, Code)};
                {ok, Consumed} ->
                    case persist_resources(Tx, PlayerId, Consumed) of
                        ok -> persist_pre_fence(Tx, PlayerId, OwnerId, Epoch, CommandId,
                            CorrelationId, WorldId, X, Y, PX, PY, Now, Duration,
                            TaskId, BuildingId, Consumed);
                        {error, Reason} -> {error, Reason}
                    end
            end
    end.

-spec load_resources(slg_store_api:tx(), pos_integer()) -> {ok, [map()]} | {error, term()}.
load_resources(Tx, PlayerId) ->
    Sql = <<"SELECT resource_type, amount, capacity, rate_per_second, version, "
        "CAST(UNIX_TIMESTAMP(last_settled_at) AS UNSIGNED) FROM player_resources "
        "WHERE player_id = ? ORDER BY resource_type FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [PlayerId]) of
        {ok, _Columns, []} -> {error, slg_world_error:new(internal, player_resources_missing)};
        {ok, _Columns, Rows} -> {ok, [#{resource_type => to_binary(Type), amount => Amount,
            capacity => Capacity, rate_per_second => Rate, version => Version,
            settled_at => SettledAt} || [Type, Amount, Capacity, Rate, Version, SettledAt] <- Rows]};
        {error, Reason} -> {error, Reason}
    end.

-spec persist_resources(slg_store_api:tx(), pos_integer(), [map()]) -> ok | {error, term()}.
persist_resources(_Tx, _PlayerId, []) -> ok;
persist_resources(Tx, PlayerId, [#{resource_type := Type, amount := Amount,
        settled_at := SettledAt, version := Version} | Rest]) ->
    Sql = <<"UPDATE player_resources SET amount = ?, last_settled_at = FROM_UNIXTIME(?), "
        "version = version + 1 WHERE player_id = ? AND resource_type = ? AND version = ?">>,
    case slg_store_api:query(Tx, Sql, [Amount, SettledAt, PlayerId, Type, Version]) of
        ok -> persist_resources(Tx, PlayerId, Rest);
        {error, Reason} -> {error, Reason}
    end.

-spec persist_pre_fence(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), binary(),
    binary(), pos_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer(),
    non_neg_integer(), non_neg_integer(), pos_integer(), binary(), pos_integer(), [map()]) ->
    {ok, map()} | {error, term()}.
persist_pre_fence(Tx, PlayerId, OwnerId, Epoch, CommandId, CorrelationId, WorldId, X, Y,
        PX, PY, Now, Duration, TaskId, BuildingId, Resources) ->
    Building = #{building_id => BuildingId, world_id => WorldId, player_id => PlayerId,
        x => X, y => Y, building_type => <<"fort">>, state => <<"constructing">>,
        task_id => TaskId, started_at => Now, finish_at => Now + Duration,
        version => 1},
    Result = #{building => Building, resources => public_resources(Resources)},
    Payload = iolist_to_binary(json:encode(Result)),
    Task = #{task_id => TaskId, task_type => <<"world.fort.complete.v1">>,
        aggregate_type => <<"world_building">>, aggregate_id => BuildingId,
        command_id => CommandId, deadline => Now + Duration,
        payload => #{building_id => BuildingId, world_id => WorldId,
            partition_x => PX, partition_y => PY}, payload_version => 1, max_attempts => 10},
    TileEvent = #{event_id => slg_world_fort:event_id(), aggregate_type => <<"world_building">>,
        aggregate_id => BuildingId, event_type => <<"tile.changed.v1">>,
        recipient_player_id => PlayerId, correlation_id => CorrelationId,
        payload => #{world_id => WorldId, x => X, y => Y, building_id => BuildingId,
            building_state => <<"constructing">>, task_id => TaskId}, payload_version => 1},
    TaskEvent = #{event_id => slg_world_fort:event_id(), aggregate_type => <<"task">>,
        aggregate_id => BuildingId, event_type => <<"task.changed.v1">>,
        recipient_player_id => PlayerId, correlation_id => CorrelationId,
        payload => #{task_id => TaskId, task_type => <<"world.fort.complete.v1">>,
            status => <<"pending">>, aggregate_id => BuildingId}, payload_version => 1},
    CommandSql = <<"UPDATE processed_commands SET result_payload = ?, "
        "processed_at = UTC_TIMESTAMP(6) WHERE command_id = ? AND owner_id = ?">>,
    case slg_store_api:query(Tx, CommandSql, [Payload, CommandId, PlayerId]) of
        ok ->
            case slg_store_api:enqueue_task(Tx, Task) of
                {ok, TaskId} ->
                    case enqueue_events(Tx, [TileEvent, TaskEvent]) of
                        ok -> final_reservation(Tx, OwnerId, Epoch, Building, Result);
                        {error, Reason} -> {error, Reason}
                    end;
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec final_reservation(slg_store_api:tx(), binary(), pos_integer(), map(), map()) ->
    {ok, map()} | {error, term()}.
final_reservation(Tx, OwnerId, Epoch, Building, Result) ->
    %% 这是开始事务最后一条领域 mutation。INSERT ... SELECT 把地块唯一占用与实时 lease
    %% 谓词合并为一次数据库裁决；事务排队导致租约过期时 ROW_COUNT=0 并整体回滚。
    Sql = <<"INSERT INTO world_buildings (id, world_id, player_id, x, y, partition_x, "
        "partition_y, building_type, state, task_id, owner_epoch, started_at, finish_at) "
        "SELECT ?, ?, ?, ?, ?, ?, ?, 'fort', 'constructing', ?, ?, FROM_UNIXTIME(?), "
        "FROM_UNIXTIME(?) FROM partition_leases pl WHERE pl.world_id = ? "
        "AND pl.partition_x = ? AND pl.partition_y = ? AND pl.owner_instance_id = ? "
        %% UTC_TIMESTAMP()/NOW() 在 MySQL 中固定为语句开始时刻；最终 DML 可能等待 lease 行锁，
        %% 必须使用执行时钟 SYSDATE()，才能拒绝等待期间自然到期的 lease。
        "AND pl.epoch = ? AND pl.lease_until > SYSDATE(6)">>,
    Params = [maps:get(building_id, Building), maps:get(world_id, Building),
        maps:get(player_id, Building), maps:get(x, Building), maps:get(y, Building),
        maps:get(x, Building) div maps:get(partition_width, slg_world_config:world()),
        maps:get(y, Building) div maps:get(partition_height, slg_world_config:world()),
        maps:get(task_id, Building), Epoch, maps:get(started_at, Building),
        maps:get(finish_at, Building), maps:get(world_id, Building),
        maps:get(x, Building) div maps:get(partition_width, slg_world_config:world()),
        maps:get(y, Building) div maps:get(partition_height, slg_world_config:world()),
        OwnerId, Epoch],
    case slg_store_api:query(Tx, Sql, Params) of
        ok ->
            case row_count(Tx) of
                1 -> {ok, Result};
                0 -> {error, slg_world_error:new(not_owner, partition_lease_expired, true)};
                _ -> {error, slg_world_error:new(internal, world_build_insert_count_failed)}
            end;
        {error, #{class := constraint, code := 1062}} ->
            {error, slg_world_error:new(conflict, tile_occupied, false)};
        {error, Reason} -> {error, Reason}
    end.

-spec complete_tx(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    pos_integer()) -> {ok, map()} | {error, term()}.
complete_tx(Tx, TaskId, SchedulerOwnerId, PartitionOwnerId, Epoch, BuildingId) ->
    Sql = <<"SELECT wb.world_id, wb.partition_x, wb.partition_y, wb.x, wb.y, wb.player_id, "
        "wb.state, wb.task_id, wb.completed_task_id, wb.version, "
        "wb.finish_at <= UTC_TIMESTAMP(6), t.status, t.claim_owner, "
        "t.claim_until > UTC_TIMESTAMP(6) FROM world_buildings wb "
        "JOIN tasks t ON t.task_id = wb.task_id WHERE wb.id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [BuildingId]) of
        {ok, _Columns, [[WorldId, _PX, _PY, X, Y, PlayerId, <<"completed">>, TaskId,
                TaskId, Version, _Due, <<"succeeded">>, _Owner, _Valid]]} ->
            {ok, completion_result(BuildingId, WorldId, PlayerId, X, Y, Version,
                already_completed)};
        {ok, _Columns, [[WorldId, PX, PY, X, Y, PlayerId, <<"constructing">>, TaskId,
                _CompletedTask, Version, 1, <<"running">>, SchedulerOwnerId, 1]]} ->
            final_completion(Tx, TaskId, SchedulerOwnerId, PartitionOwnerId, Epoch,
                BuildingId, WorldId, PX, PY, PlayerId, X, Y, Version);
        {ok, _Columns, [[_WorldId, _PX, _PY, _X, _Y, _PlayerId, _State, _StoredTask,
                _CompletedTask, _Version, _Due, _TaskState, _Owner, _Valid]]} ->
            {error, slg_world_error:new(conflict, world_build_task_not_ready, true)};
        {ok, _Columns, []} -> {error, slg_world_error:new(validation, world_building_not_found)};
        {error, Reason} -> {error, Reason}
    end.

-spec final_completion(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    pos_integer(), pos_integer(), non_neg_integer(), non_neg_integer(), pos_integer(),
    non_neg_integer(), non_neg_integer(), pos_integer()) -> {ok, map()} | {error, term()}.
final_completion(Tx, TaskId, SchedulerOwnerId, PartitionOwnerId, Epoch, BuildingId,
        WorldId, _PX, _PY, PlayerId, X, Y, Version) ->
    TileEvent = #{event_id => slg_world_fort:event_id(), aggregate_type => <<"world_building">>,
        aggregate_id => BuildingId, recipient_player_id => PlayerId,
        event_type => <<"tile.changed.v1">>, correlation_id => TaskId,
        payload => #{world_id => WorldId, x => X, y => Y, building_id => BuildingId,
            building_state => <<"completed">>, task_id => TaskId}, payload_version => 1},
    TaskEvent = #{event_id => slg_world_fort:event_id(), aggregate_type => <<"task">>,
        aggregate_id => BuildingId, recipient_player_id => PlayerId,
        event_type => <<"task.changed.v1">>, correlation_id => TaskId,
        payload => #{task_id => TaskId, task_type => <<"world.fort.complete.v1">>,
            status => <<"succeeded">>, aggregate_id => BuildingId}, payload_version => 1},
    case enqueue_events(Tx, [TileEvent, TaskEvent]) of
        {error, Reason} -> {error, Reason};
        ok ->
            Result = completion_result(BuildingId, WorldId, PlayerId, X, Y, Version + 1,
                completed),
            %% 对外 facade 返回稳定 atom，落库 JSON 只保存跨语言可读的 binary 枚举。
            ResultJson = iolist_to_binary(json:encode(Result#{outcome := <<"completed">>})),
            %% 多表 UPDATE 是完成事务最后一条 mutation：building 状态与 task 终态一起提交，
            %% 同时匹配 scheduler claim 和当前 Partition lease，任一过期都不能留下半完成状态。
            Sql = <<"UPDATE world_buildings wb JOIN tasks t ON t.task_id = wb.task_id "
                "JOIN partition_leases pl ON pl.world_id = wb.world_id "
                "AND pl.partition_x = wb.partition_x AND pl.partition_y = wb.partition_y "
                "SET wb.state = 'completed', wb.completed_task_id = ?, "
                "wb.completed_at = UTC_TIMESTAMP(6), wb.owner_epoch = ?, wb.version = wb.version + 1, "
                "t.status = 'succeeded', t.result_payload = ?, t.claim_owner = NULL, "
                "t.claim_until = NULL, t.completed_at = UTC_TIMESTAMP(6), "
                "t.updated_at = UTC_TIMESTAMP(6), t.last_error = NULL "
                "WHERE wb.id = ? AND wb.state = 'constructing' AND wb.task_id = ? "
                "AND wb.finish_at <= UTC_TIMESTAMP(6) AND t.status = 'running' "
                %% NOW()/UTC_TIMESTAMP() 是 statement timestamp；SYSDATE() 才会在取得最终行锁后
                %% 重新观察当前时间，防止锁等待期间过期的 claim/lease 越过终态 fence。
                "AND t.claim_owner = ? AND t.claim_until > SYSDATE(6) "
                "AND pl.owner_instance_id = ? AND pl.epoch = ? "
                "AND pl.lease_until > SYSDATE(6)">>,
            Params = [TaskId, Epoch, ResultJson, BuildingId, TaskId, SchedulerOwnerId,
                PartitionOwnerId, Epoch],
            BarrierMetadata = #{task_id => TaskId, building_id => BuildingId,
                scheduler_owner_id => SchedulerOwnerId,
                partition_owner_id => PartitionOwnerId, epoch => Epoch},
            ok = slg_world_config:final_dml_barrier(
                fort_complete, before, BarrierMetadata),
            case slg_store_api:query(Tx, Sql, Params) of
                ok ->
                    ok = slg_world_config:final_dml_barrier(
                        fort_complete, 'after', BarrierMetadata),
                    case row_count(Tx) of
                        2 -> {ok, Result};
                        _ -> {error, slg_world_error:new(not_owner,
                            completion_fence_rejected, true)}
                    end;
                {error, Reason} -> {error, Reason}
            end
    end.

-spec enqueue_events(slg_store_api:tx(), [map()]) -> ok | {error, term()}.
enqueue_events(_Tx, []) -> ok;
enqueue_events(Tx, [Event | Rest]) ->
    case slg_store_api:enqueue_outbox(Tx, Event) of
        ok -> enqueue_events(Tx, Rest);
        {error, Reason} -> {error, Reason}
    end.

-spec completion_result(pos_integer(), pos_integer(), pos_integer(), non_neg_integer(),
    non_neg_integer(), pos_integer(), completed | already_completed) -> map().
completion_result(BuildingId, WorldId, PlayerId, X, Y, Version, Outcome) ->
    #{building_id => BuildingId, world_id => WorldId, player_id => PlayerId,
        x => X, y => Y, building_type => <<"fort">>, state => <<"completed">>,
        version => Version, outcome => Outcome}.

-spec decode_result(term()) -> {ok, map()} | {error, map()}.
decode_result(Json0) ->
    try json:decode(to_binary(Json0)) of
        #{<<"building">> := Building, <<"resources">> := Resources} ->
            {ok, #{building => atomize_building(Building),
                resources => [atomize_resource(Resource) || Resource <- Resources]}};
        _ -> {error, slg_world_error:new(internal, invalid_command_result)}
    catch _:_ -> {error, slg_world_error:new(internal, invalid_command_result)}
    end.

-spec atomize_building(map()) -> map().
atomize_building(Map) -> #{building_id => maps:get(<<"building_id">>, Map),
    world_id => maps:get(<<"world_id">>, Map), player_id => maps:get(<<"player_id">>, Map),
    x => maps:get(<<"x">>, Map), y => maps:get(<<"y">>, Map),
    building_type => maps:get(<<"building_type">>, Map), state => maps:get(<<"state">>, Map),
    task_id => maps:get(<<"task_id">>, Map), started_at => maps:get(<<"started_at">>, Map),
    finish_at => maps:get(<<"finish_at">>, Map), version => maps:get(<<"version">>, Map)}.

-spec atomize_resource(map()) -> map().
atomize_resource(Map) -> #{resource_type => maps:get(<<"resource_type">>, Map),
    amount => maps:get(<<"amount">>, Map), capacity => maps:get(<<"capacity">>, Map),
    rate_per_second => maps:get(<<"rate_per_second">>, Map),
    version => maps:get(<<"version">>, Map)}.

-spec public_resources([map()]) -> [map()].
public_resources(Resources) -> [maps:with([resource_type, amount, capacity,
    rate_per_second, version], Resource#{version := maps:get(version, Resource) + 1})
    || Resource <- Resources].

-spec row_count(slg_store_api:tx()) -> integer().
row_count(Tx) ->
    case slg_store_api:query(Tx, <<"SELECT ROW_COUNT()">>, []) of
        {ok, _Columns, [[Count]]} when is_integer(Count) -> Count;
        {ok, _Columns, [[Count]]} when is_binary(Count) -> binary_to_integer(Count);
        _ -> -1
    end.

-spec building_id(binary()) -> pos_integer().
building_id(CommandId) ->
    <<Value:63/unsigned-big, _/bitstring>> = crypto:hash(sha256,
        <<"world-building-id:", CommandId/binary>>),
    Value + 1.

-spec normalize(term(), atom()) -> {ok, map()} | {error, map()}.
normalize({ok, Value}, _Fallback) -> {ok, Value};
normalize({error, #{code := _} = Error}, _Fallback) -> {error, Error};
normalize({error, StoreError}, _Fallback) when is_map(StoreError) ->
    {error, slg_world_error:from_store(StoreError)};
normalize(_Other, Fallback) -> {error, slg_world_error:new(internal, Fallback)}.

-spec map_building([term()]) -> map().
map_building([Id, PlayerId, X, Y, Type, State, FinishAt]) ->
    #{building_id => integer(Id), player_id => integer(PlayerId), x => integer(X),
        y => integer(Y), building_type => to_binary(Type), state => to_binary(State),
        finish_at => integer(FinishAt)}.

-spec integer(term()) -> non_neg_integer().
integer(Value) when is_integer(Value), Value >= 0 -> Value;
integer(Value) when is_binary(Value) -> binary_to_integer(Value).

-spec nullish(term()) -> boolean().
nullish(null) -> true;
nullish(undefined) -> true;
nullish(<<>>) -> true;
nullish(_) -> false.

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).
