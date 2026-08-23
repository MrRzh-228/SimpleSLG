-module(slg_world_march_repository).

%% @doc 行军 MySQL 权威仓储。寻路读取不可变 tiles 快照；提交事务重新锁定目标地块，
%% 并把 troop 的 fenced UPDATE 放在最后，确保 lease 在真正产生领域效果时仍有效。
-export([load_terrain/4, start_march/6, arrive_march/5, confirm_source/5]).

-spec load_terrain(pos_integer(), {non_neg_integer(), non_neg_integer()},
    {non_neg_integer(), non_neg_integer()}, map()) ->
    {ok, #{terrain := map(), truncated := boolean(), loaded_tiles := non_neg_integer(),
        bounds := map()}} | {error, map()}.
load_terrain(WorldId, Start, Target, Rule) when is_integer(WorldId), WorldId > 0 ->
    case slg_world_pathfinding:terrain_window(Start, Target, slg_world_config:world(), Rule) of
        {ok, Bounds = #{min_x := MinX, min_y := MinY, max_x := MaxX, max_y := MaxY,
                max_tiles := MaxTiles, truncated := Truncated}} ->
            Sql = <<"SELECT x, y, passable, move_cost FROM tiles WHERE world_id = ? "
                "AND x BETWEEN ? AND ? AND y BETWEEN ? AND ? ORDER BY y, x LIMIT ?">>,
            case slg_store_api:query(Sql,
                    [WorldId, MinX, MaxX, MinY, MaxY, MaxTiles + 1]) of
                {ok, _Columns, Rows} when length(Rows) =< MaxTiles ->
                    Terrain = maps:from_list([{{X, Y}, Cost}
                        || [X, Y, Passable, Cost] <- Rows, Passable =:= 1]),
                    {ok, #{terrain => Terrain, truncated => Truncated,
                        loaded_tiles => length(Rows), bounds => Bounds}};
                {ok, _Columns, _Rows} ->
                    {error, slg_world_error:new(validation, path_too_complex)};
                {error, Error} -> {error, slg_world_error:from_store(Error)};
                _ -> {error, slg_world_error:new(internal, terrain_load_failed, true)}
            end;
        {error, path_too_complex} ->
            {error, slg_world_error:new(validation, path_too_complex)}
    end;
load_terrain(_WorldId, _Start, _Target, _Rule) ->
    {error, slg_world_error:new(validation, world_not_found)}.

-spec start_march(pos_integer(), binary(), pos_integer(), map(), non_neg_integer(), map()) ->
    {ok, map()} | {error, map()}.
start_march(PlayerId, OwnerId, Epoch, Command = #{command_id := CommandId}, Now, Plan)
        when is_integer(PlayerId), PlayerId > 0, is_binary(OwnerId), byte_size(OwnerId) > 0,
        is_integer(Epoch), Epoch > 0, is_binary(CommandId), is_integer(Now), Now >= 0 ->
    normalize(slg_store_api:transaction(fun(Tx) ->
        start_tx(Tx, PlayerId, OwnerId, Epoch, Command, Now, Plan)
    end), march_start_failed);
start_march(_PlayerId, _OwnerId, _Epoch, _Command, _Now, _Plan) ->
    {error, slg_world_error:new(validation, invalid_march_command)}.

%% @doc 目标 owner 的唯一接收事务：arrival claim、目标 lease 与 march 状态必须同时有效；
%% troop 的唯一权威坐标在此移动，并创建稳定 source-confirm task。
-spec arrive_march(binary(), binary(), binary(), pos_integer(), pos_integer()) ->
    {ok, map()} | {error, map()}.
arrive_march(TaskId, SchedulerOwnerId, TargetOwnerId, Epoch, MarchId)
        when is_binary(TaskId), is_binary(SchedulerOwnerId), is_binary(TargetOwnerId),
        is_integer(Epoch), Epoch > 0, is_integer(MarchId), MarchId > 0 ->
    normalize(slg_store_api:transaction(fun(Tx) ->
        arrive_tx(Tx, TaskId, SchedulerOwnerId, TargetOwnerId, Epoch, MarchId)
    end), march_arrival_failed);
arrive_march(_TaskId, _SchedulerOwnerId, _TargetOwnerId, _Epoch, _MarchId) ->
    {error, slg_world_error:new(validation, invalid_march_arrival)}.

%% @doc 源确认只改变 awaiting_source_confirm；重复 task 或进程重启读取 completed 即成功。
-spec confirm_source(binary(), binary(), binary(), pos_integer(), pos_integer()) ->
    {ok, map()} | {error, map()}.
confirm_source(TaskId, SchedulerOwnerId, SourceOwnerId, Epoch, MarchId)
        when is_binary(TaskId), is_binary(SchedulerOwnerId), is_binary(SourceOwnerId),
        is_integer(Epoch), Epoch > 0, is_integer(MarchId), MarchId > 0 ->
    normalize(slg_store_api:transaction(fun(Tx) ->
        confirm_tx(Tx, TaskId, SchedulerOwnerId, SourceOwnerId, Epoch, MarchId)
    end), march_source_confirmation_failed);
confirm_source(_TaskId, _SchedulerOwnerId, _SourceOwnerId, _Epoch, _MarchId) ->
    {error, slg_world_error:new(validation, invalid_march_source_confirmation)}.

-spec start_tx(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), map(),
    non_neg_integer(), map()) -> {ok, map()} | {error, term()}.
start_tx(Tx, PlayerId, OwnerId, Epoch, Command = #{command_id := CommandId}, Now, Plan) ->
    Hash = slg_world_march:request_hash(Command),
    Sql = <<"INSERT INTO processed_commands (command_id, command_type, owner_id, request_hash, "
        "expires_at) VALUES (?, 'world.march.start', ?, ?, DATE_ADD(UTC_TIMESTAMP(6), "
        "INTERVAL 7 DAY)) ON DUPLICATE KEY UPDATE command_id = VALUES(command_id)">>,
    case slg_store_api:query(Tx, Sql, [CommandId, PlayerId, Hash]) of
        ok -> resolve_command(Tx, PlayerId, OwnerId, Epoch, Command, Hash, Now, Plan);
        {error, Reason} -> {error, Reason}
    end.

-spec resolve_command(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), map(),
    binary(), non_neg_integer(), map()) -> {ok, map()} | {error, term()}.
resolve_command(Tx, PlayerId, OwnerId, Epoch, Command = #{command_id := CommandId},
        Hash, Now, Plan) ->
    Sql = <<"SELECT command_type, owner_id, request_hash, CAST(result_payload AS CHAR) "
        "FROM processed_commands WHERE command_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [CommandId]) of
        {ok, _Columns, [[<<"world.march.start">>, PlayerId, Hash, Result]]} ->
            case nullish(Result) of
                true -> create_march(Tx, PlayerId, OwnerId, Epoch, Command, Now, Plan);
                false -> decode_result(Result)
            end;
        {ok, _Columns, [_]} -> {error, slg_world_error:new(conflict, command_id_reused)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_world_error:new(internal, command_resolution_failed)}
    end.

-spec create_march(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), map(),
    non_neg_integer(), map()) -> {ok, map()} | {error, term()}.
create_march(Tx, PlayerId, OwnerId, Epoch,
        Command = #{command_id := CommandId,
            troop_id := TroopId, world_id := WorldId, start_x := SX, start_y := SY,
            target_x := TX, target_y := TY}, _SubmittedAt,
        Plan = #{path := Path, total_cost := Cost,
            duration_seconds := Duration}) ->
    World = slg_world_config:world(),
    {ok, {WorldId, SPX, SPY}} = slg_world_map:partition_id(WorldId, SX, SY, World),
    {ok, {WorldId, TPX, TPY}} = slg_world_map:partition_id(WorldId, TX, TY, World),
    MarchId = slg_world_march:march_id(CommandId),
    ArrivalTaskId = slg_world_march:arrival_task_id(CommandId),
    case lock_troop_and_target(Tx, PlayerId, TroopId, WorldId, SX, SY, TX, TY) of
        {ok, RecipientPlayerId} ->
            %% facade 传入的 Now 只表示 admission 时刻，不能决定权威 duration。排队、terrain
            %% I/O 与 A* 完成后在事务内读取 MySQL 执行时钟，避免短行军提交时已经到期。
            case db_utc_seconds(Tx) of
                {ok, StartedAt} ->
                    ArriveAt = StartedAt + Duration,
                    Result = #{march_id => MarchId, troop_id => TroopId, world_id => WorldId,
                        state => <<"marching">>, path => coordinate_maps(Path), path_cost => Cost,
                        started_at => StartedAt, arrive_at => ArriveAt,
                        arrival_task_id => ArrivalTaskId, version => 1},
                    case persist_before_fence(Tx, RecipientPlayerId, Epoch, Command, Plan, Result,
                            {SPX, SPY}, {TPX, TPY}) of
                        ok -> final_source_fence(Tx, TroopId, MarchId, OwnerId, Epoch,
                            WorldId, SPX, SPY, Result);
                        {error, Reason} -> {error, Reason}
                    end;
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec lock_troop_and_target(slg_store_api:tx(), pos_integer(), pos_integer(), pos_integer(),
    non_neg_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer()) ->
    {ok, pos_integer()} | {error, term()}.
lock_troop_and_target(Tx, PlayerId, TroopId, WorldId, SX, SY, TX, TY) ->
    TroopSql = <<"SELECT player_id, state, world_id, x, y, active_march_id FROM troops "
        "WHERE id = ? AND player_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, TroopSql, [TroopId, PlayerId]) of
        {ok, _Columns, [[AuthoritativePlayerId, State, ActualWorldId, ActualX, ActualY, Active]]} ->
            case slg_world_march:validate_troop_start(State, not nullish(Active),
                    {ActualWorldId, ActualX, ActualY}, {WorldId, SX, SY}) of
                ok -> case lock_target(Tx, WorldId, TX, TY) of
                    ok -> {ok, AuthoritativePlayerId};
                    {error, _} = Error -> Error
                end;
                {error, Code} -> {error, troop_start_error(Code)}
            end;
        {ok, _Columns, []} -> {error, slg_world_error:new(forbidden, troop_not_owned)};
        {error, Reason} -> {error, Reason}
    end.

-spec troop_start_error(troop_busy | troop_not_idle | troop_origin_mismatch) -> map().
troop_start_error(troop_origin_mismatch) ->
    slg_world_error:new(conflict, troop_origin_mismatch, false);
troop_start_error(Code) ->
    slg_world_error:new(conflict, Code, true).

-spec lock_target(slg_store_api:tx(), pos_integer(), non_neg_integer(), non_neg_integer()) ->
    ok | {error, term()}.
lock_target(Tx, WorldId, X, Y) ->
    case slg_store_api:query(Tx, <<"SELECT passable FROM tiles WHERE world_id = ? AND x = ? "
            "AND y = ? FOR UPDATE">>, [WorldId, X, Y]) of
        {ok, _Columns, [[1]]} -> ok;
        {ok, _Columns, [[_]]} -> {error, slg_world_error:new(validation, target_not_passable)};
        {ok, _Columns, []} -> {error, slg_world_error:new(validation, tile_not_found)};
        {error, Reason} -> {error, Reason}
    end.

-spec persist_before_fence(slg_store_api:tx(), pos_integer(), pos_integer(), map(), map(),
    map(), {non_neg_integer(), non_neg_integer()}, {non_neg_integer(), non_neg_integer()}) ->
    ok | {error, term()}.
persist_before_fence(Tx, PlayerId, Epoch,
        #{command_id := CommandId, correlation_id := CorrelationId, troop_id := TroopId,
            world_id := WorldId, start_x := SX, start_y := SY, target_x := TX, target_y := TY},
        #{path := Path, total_cost := Cost, searched_nodes := Searched,
            config_version := ConfigVersion},
        Result = #{march_id := MarchId, arrival_task_id := TaskId,
            started_at := StartedAt, arrive_at := ArriveAt}, {SPX, SPY}, {TPX, TPY}) ->
    PathJson = iolist_to_binary(json:encode(coordinate_maps(Path))),
    Insert = <<"INSERT INTO marches (id, command_id, correlation_id, player_id, troop_id, "
        "world_id, source_x, source_y, target_x, target_y, source_partition_x, "
        "source_partition_y, target_partition_x, target_partition_y, path, path_cost, "
        "searched_nodes, config_version, state, arrival_task_id, source_owner_epoch, "
        "started_at, arrive_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
        "'marching', ?, ?, FROM_UNIXTIME(?), FROM_UNIXTIME(?))">>,
    Params = [MarchId, CommandId, CorrelationId, PlayerId, TroopId, WorldId, SX, SY, TX, TY,
        SPX, SPY, TPX, TPY, PathJson, Cost, Searched, ConfigVersion, TaskId, Epoch,
        StartedAt, ArriveAt],
    Task = #{task_id => TaskId, task_type => <<"world.march.arrive.v1">>,
        aggregate_type => <<"march">>, aggregate_id => MarchId, command_id => CommandId,
        deadline => ArriveAt, payload => #{march_id => MarchId, world_id => WorldId,
            target_partition_x => TPX, target_partition_y => TPY}, payload_version => 1,
        max_attempts => 10},
    Payload = iolist_to_binary(json:encode(Result)),
    Event = #{event_id => slg_world_march:event_id(<<"started">>, CommandId),
        aggregate_type => <<"march">>, aggregate_id => MarchId,
        recipient_player_id => PlayerId, event_type => <<"march.started.v1">>,
        correlation_id => CorrelationId,
        payload => Result, payload_version => 1},
    TaskEvent = #{event_id => slg_world_march:event_id(<<"arrival-task-created">>, CommandId),
        aggregate_type => <<"task">>, aggregate_id => MarchId,
        recipient_player_id => PlayerId, event_type => <<"task.changed.v1">>,
        correlation_id => CorrelationId,
        payload => #{task_id => TaskId, task_type => <<"world.march.arrive.v1">>,
            status => <<"pending">>, aggregate_id => MarchId}, payload_version => 1},
    steps([fun() -> slg_store_api:query(Tx, Insert, Params) end,
        fun() -> case slg_store_api:enqueue_task(Tx, Task) of {ok, TaskId} -> ok; E -> E end end,
        fun() -> slg_store_api:query(Tx, <<"UPDATE processed_commands SET result_payload = ? "
            "WHERE command_id = ? AND result_payload IS NULL">>, [Payload, CommandId]) end,
        fun() -> enqueue_events(Tx, [Event, TaskEvent]) end]).

-spec final_source_fence(slg_store_api:tx(), pos_integer(), pos_integer(), binary(),
    pos_integer(), pos_integer(), non_neg_integer(), non_neg_integer(), map()) ->
    {ok, map()} | {error, term()}.
final_source_fence(Tx, TroopId, MarchId, OwnerId, Epoch, WorldId, PX, PY, Result) ->
    Sql = <<"UPDATE troops t JOIN partition_leases pl ON pl.world_id = t.world_id "
        "AND pl.partition_x = t.partition_x AND pl.partition_y = t.partition_y "
        "SET t.state = 'marching', t.active_march_id = ?, t.version = t.version + 1 "
        "WHERE t.id = ? AND t.state = 'idle' AND t.active_march_id IS NULL "
        "AND t.world_id = ? AND t.partition_x = ? AND t.partition_y = ? "
        "AND pl.owner_instance_id = ? AND pl.epoch = ? AND pl.lease_until > SYSDATE(6)">>,
    case slg_store_api:query(Tx, Sql, [MarchId, TroopId, WorldId, PX, PY, OwnerId, Epoch]) of
        ok -> case row_count(Tx) of
            1 -> {ok, Result};
            _ -> {error, slg_world_error:new(not_owner, march_source_fence_rejected, true)}
        end;
        {error, Reason} -> {error, Reason}
    end.

-spec arrive_tx(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    pos_integer()) -> {ok, map()} | {error, term()}.
arrive_tx(Tx, TaskId, SchedulerOwnerId, TargetOwnerId, Epoch, MarchId) ->
    Sql = <<"SELECT m.player_id, m.state, m.troop_id, m.world_id, m.target_x, m.target_y, "
        "m.target_partition_x, m.target_partition_y, m.correlation_id, "
        "m.source_partition_x, m.source_partition_y, m.source_confirm_task_id, "
        "t.status FROM marches m JOIN tasks t ON t.task_id = m.arrival_task_id "
        "WHERE m.id = ? AND m.arrival_task_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [MarchId, TaskId]) of
        {ok, _Columns, [[_PlayerId, <<"completed">>, TroopId, WorldId, X, Y, _TPX, _TPY,
                _CorrelationId, _SPX, _SPY, ConfirmTaskId, <<"succeeded">>]]} ->
            {ok, arrival_result(MarchId, TroopId, WorldId, X, Y, ConfirmTaskId,
                already_arrived)};
        {ok, _Columns, [[_PlayerId, <<"awaiting_source_confirm">>, TroopId, WorldId, X, Y,
                _TPX, _TPY, _CorrelationId, _SPX, _SPY, ConfirmTaskId, <<"succeeded">>]]} ->
            {ok, arrival_result(MarchId, TroopId, WorldId, X, Y, ConfirmTaskId,
                already_arrived)};
        {ok, _Columns, [[PlayerId, <<"marching">>, TroopId, WorldId, X, Y, TPX, TPY,
                CorrelationId, SPX, SPY, _ConfirmTaskId, <<"running">>]]} ->
            ConfirmTaskId = slg_world_march:source_confirm_task_id(MarchId),
            Result = arrival_result(MarchId, TroopId, WorldId, X, Y, ConfirmTaskId, arrived),
            ConfirmTask = #{task_id => ConfirmTaskId,
                task_type => <<"world.march.source_confirm.v1">>,
                aggregate_type => <<"march">>, aggregate_id => MarchId, command_id => null,
                deadline => slg_core_api:utc_seconds(), payload => #{march_id => MarchId,
                    world_id => WorldId, source_partition_x => SPX,
                    source_partition_y => SPY}, payload_version => 1, max_attempts => 10},
            case slg_store_api:enqueue_task(Tx, ConfirmTask) of
                {ok, ConfirmTaskId} ->
                    case enqueue_arrival_events(Tx, Result, to_binary(CorrelationId), TaskId,
                            PlayerId) of
                        ok -> final_target_fence(Tx, TaskId, SchedulerOwnerId, TargetOwnerId,
                            Epoch, MarchId, TroopId, WorldId, X, Y, TPX, TPY,
                            ConfirmTaskId, Result);
                        {error, Reason} -> {error, Reason}
                    end;
                {error, Reason} -> {error, Reason}
            end;
        {ok, _Columns, []} -> {error, slg_world_error:new(conflict, march_not_found)};
        {ok, _Columns, [_]} ->
            {error, slg_world_error:new(not_owner, march_arrival_claim_rejected, true)};
        {error, Reason} -> {error, Reason}
    end.

-spec final_target_fence(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    pos_integer(), pos_integer(), pos_integer(), non_neg_integer(), non_neg_integer(),
    non_neg_integer(), non_neg_integer(), binary(), map()) -> {ok, map()} | {error, term()}.
final_target_fence(Tx, TaskId, SchedulerOwnerId, TargetOwnerId, Epoch, MarchId, TroopId,
        WorldId, X, Y, TPX, TPY, ConfirmTaskId, Result) ->
    ResultJson = iolist_to_binary(json:encode(Result)),
    Sql = <<"UPDATE marches m JOIN troops tr ON tr.id = m.troop_id "
        "JOIN tasks t ON t.task_id = m.arrival_task_id "
        "JOIN partition_leases pl ON pl.world_id = m.world_id "
        "AND pl.partition_x = m.target_partition_x AND pl.partition_y = m.target_partition_y "
        "SET m.state = 'awaiting_source_confirm', m.source_confirm_task_id = ?, "
        "m.target_owner_epoch = ?, m.arrived_at = UTC_TIMESTAMP(6), m.version = m.version + 1, "
        "tr.world_id = ?, tr.x = ?, tr.y = ?, tr.partition_x = ?, tr.partition_y = ?, "
        "tr.version = tr.version + 1, t.status = 'succeeded', t.result_payload = ?, "
        "t.claim_owner = NULL, t.claim_until = NULL, t.completed_at = UTC_TIMESTAMP(6), "
        "t.updated_at = UTC_TIMESTAMP(6), t.last_error = NULL "
        "WHERE m.id = ? AND m.state = 'marching' AND tr.id = ? "
        "AND tr.state = 'marching' AND tr.active_march_id = m.id "
        "AND t.task_id = ? AND t.status = 'running' AND t.claim_owner = ? "
        "AND t.claim_until > SYSDATE(6) AND pl.owner_instance_id = ? AND pl.epoch = ? "
        "AND pl.lease_until > SYSDATE(6)">>,
    Params = [ConfirmTaskId, Epoch, WorldId, X, Y, TPX, TPY, ResultJson,
        MarchId, TroopId, TaskId, SchedulerOwnerId, TargetOwnerId, Epoch],
    BarrierMetadata = #{task_id => TaskId, march_id => MarchId,
        scheduler_owner_id => SchedulerOwnerId,
        partition_owner_id => TargetOwnerId, epoch => Epoch},
    ok = slg_world_config:final_dml_barrier(march_arrive, before, BarrierMetadata),
    case slg_store_api:query(Tx, Sql, Params) of
        ok ->
            ok = slg_world_config:final_dml_barrier(
                march_arrive, 'after', BarrierMetadata),
            case row_count(Tx) of
                3 -> {ok, Result};
                _ -> {error, slg_world_error:new(not_owner,
                    march_target_fence_rejected, true)}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec confirm_tx(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    pos_integer()) -> {ok, map()} | {error, term()}.
confirm_tx(Tx, TaskId, SchedulerOwnerId, SourceOwnerId, Epoch, MarchId) ->
    Sql = <<"SELECT m.player_id, m.state, m.troop_id, m.world_id, m.target_x, m.target_y, "
        "m.source_partition_x, m.source_partition_y, m.correlation_id, t.status "
        "FROM marches m JOIN tasks t ON t.task_id = m.source_confirm_task_id "
        "WHERE m.id = ? AND m.source_confirm_task_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [MarchId, TaskId]) of
        {ok, _Columns, [[_PlayerId, <<"completed">>, TroopId, WorldId, X, Y, _SPX, _SPY,
                _CorrelationId, <<"succeeded">>]]} ->
            {ok, completion_result(MarchId, TroopId, WorldId, X, Y, already_completed)};
        {ok, _Columns, [[PlayerId, <<"awaiting_source_confirm">>, TroopId, WorldId, X, Y,
                _SPX, _SPY, CorrelationId, <<"running">>]]} ->
            Result = completion_result(MarchId, TroopId, WorldId, X, Y, completed),
            Event = #{event_id => slg_world_march:event_id(<<"completed">>,
                integer_to_binary(MarchId)), aggregate_type => <<"march">>,
                aggregate_id => MarchId, recipient_player_id => PlayerId,
                event_type => <<"march.completed.v1">>,
                correlation_id => to_binary(CorrelationId), payload => Result,
                payload_version => 1},
            case slg_store_api:enqueue_outbox(Tx, Event) of
                ok -> final_confirm_fence(Tx, TaskId, SchedulerOwnerId, SourceOwnerId,
                    Epoch, MarchId, TroopId, Result);
                {error, Reason} -> {error, Reason}
            end;
        {ok, _Columns, []} -> {error, slg_world_error:new(conflict, march_not_found)};
        {ok, _Columns, [_]} ->
            {error, slg_world_error:new(not_owner, march_source_claim_rejected, true)};
        {error, Reason} -> {error, Reason}
    end.

-spec final_confirm_fence(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    pos_integer(), pos_integer(), map()) ->
    {ok, map()} | {error, term()}.
final_confirm_fence(Tx, TaskId, SchedulerOwnerId, SourceOwnerId, Epoch, MarchId, TroopId,
        Result) ->
    ResultJson = iolist_to_binary(json:encode(Result)),
    Sql = <<"UPDATE marches m JOIN troops tr ON tr.id = m.troop_id "
        "JOIN tasks t ON t.task_id = m.source_confirm_task_id "
        "JOIN partition_leases pl ON pl.world_id = m.world_id "
        "AND pl.partition_x = m.source_partition_x AND pl.partition_y = m.source_partition_y "
        "SET m.state = 'completed', m.completed_at = UTC_TIMESTAMP(6), "
        "m.version = m.version + 1, tr.state = 'idle', tr.active_march_id = NULL, "
        "tr.version = tr.version + 1, t.status = 'succeeded', t.result_payload = ?, "
        "t.claim_owner = NULL, t.claim_until = NULL, t.completed_at = UTC_TIMESTAMP(6), "
        "t.updated_at = UTC_TIMESTAMP(6), t.last_error = NULL "
        "WHERE m.id = ? AND m.state = 'awaiting_source_confirm' AND tr.id = ? "
        "AND tr.state = 'marching' AND tr.active_march_id = m.id "
        "AND t.task_id = ? AND t.status = 'running' AND t.claim_owner = ? "
        "AND t.claim_until > SYSDATE(6) AND pl.owner_instance_id = ? AND pl.epoch = ? "
        "AND pl.lease_until > SYSDATE(6)">>,
    Params = [ResultJson, MarchId, TroopId, TaskId, SchedulerOwnerId, SourceOwnerId, Epoch],
    BarrierMetadata = #{task_id => TaskId, march_id => MarchId,
        scheduler_owner_id => SchedulerOwnerId,
        partition_owner_id => SourceOwnerId, epoch => Epoch},
    ok = slg_world_config:final_dml_barrier(march_confirm, before, BarrierMetadata),
    case slg_store_api:query(Tx, Sql, Params) of
        ok ->
            ok = slg_world_config:final_dml_barrier(
                march_confirm, 'after', BarrierMetadata),
            case row_count(Tx) of
                3 -> {ok, Result};
                _ -> {error, slg_world_error:new(not_owner,
                    march_source_fence_rejected, true)}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec enqueue_arrival_events(slg_store_api:tx(), map(), binary(), binary(), pos_integer()) ->
    ok | {error, term()}.
enqueue_arrival_events(Tx, Result = #{march_id := MarchId}, CorrelationId, TaskId, PlayerId) ->
    Events = [#{event_id => slg_world_march:event_id(<<"arrived">>, TaskId),
        aggregate_type => <<"march">>, aggregate_id => MarchId,
        recipient_player_id => PlayerId, event_type => <<"march.arrived.v1">>,
        correlation_id => CorrelationId,
        payload => Result, payload_version => 1},
        #{event_id => slg_world_march:event_id(<<"source-confirm-created">>, TaskId),
        aggregate_type => <<"task">>, aggregate_id => MarchId,
        recipient_player_id => PlayerId, event_type => <<"task.changed.v1">>,
        correlation_id => CorrelationId,
        payload => #{task_id => maps:get(source_confirm_task_id, Result),
            task_type => <<"world.march.source_confirm.v1">>, status => <<"pending">>,
            aggregate_id => MarchId}, payload_version => 1}],
    enqueue_events(Tx, Events).

-spec enqueue_events(slg_store_api:tx(), [map()]) -> ok | {error, term()}.
enqueue_events(_Tx, []) -> ok;
enqueue_events(Tx, [Event | Rest]) -> case slg_store_api:enqueue_outbox(Tx, Event) of
    ok -> enqueue_events(Tx, Rest);
    {error, _} = Error -> Error
end.

-spec arrival_result(pos_integer(), pos_integer(), pos_integer(), non_neg_integer(),
    non_neg_integer(), binary(), arrived | already_arrived) -> map().
arrival_result(MarchId, TroopId, WorldId, X, Y, ConfirmTaskId, Outcome) ->
    #{march_id => MarchId, troop_id => TroopId, world_id => WorldId, x => X, y => Y,
        state => <<"awaiting_source_confirm">>, source_confirm_task_id => ConfirmTaskId,
        outcome => Outcome}.

-spec completion_result(pos_integer(), pos_integer(), pos_integer(), non_neg_integer(),
    non_neg_integer(), completed | already_completed) -> map().
completion_result(MarchId, TroopId, WorldId, X, Y, Outcome) ->
    #{march_id => MarchId, troop_id => TroopId, world_id => WorldId, x => X, y => Y,
        state => <<"completed">>, outcome => Outcome}.

-spec coordinate_maps([{non_neg_integer(), non_neg_integer()}]) -> [map()].
coordinate_maps(Path) -> [#{x => X, y => Y} || {X, Y} <- Path].

-spec steps([fun(() -> ok | {error, term()})]) -> ok | {error, term()}.
steps([]) -> ok;
steps([Step | Rest]) -> case Step() of ok -> steps(Rest); {error, _} = Error -> Error end.

-spec decode_result(term()) -> {ok, map()} | {error, map()}.
decode_result(Value) ->
    try json:decode(to_binary(Value)) of
        Map when is_map(Map) -> {ok, atomize_result(Map)};
        _ -> {error, slg_world_error:new(internal, invalid_command_result)}
    catch _:_ -> {error, slg_world_error:new(internal, invalid_command_result)}
    end.

-spec atomize_result(map()) -> map().
atomize_result(Map) -> #{march_id => maps:get(<<"march_id">>, Map),
    troop_id => maps:get(<<"troop_id">>, Map), world_id => maps:get(<<"world_id">>, Map),
    state => maps:get(<<"state">>, Map), path => [#{x => maps:get(<<"x">>, Point),
        y => maps:get(<<"y">>, Point)} || Point <- maps:get(<<"path">>, Map)],
    path_cost => maps:get(<<"path_cost">>, Map), started_at => maps:get(<<"started_at">>, Map),
    arrive_at => maps:get(<<"arrive_at">>, Map),
    arrival_task_id => maps:get(<<"arrival_task_id">>, Map),
    version => maps:get(<<"version">>, Map)}.

-spec row_count(slg_store_api:tx()) -> integer().
row_count(Tx) -> case slg_store_api:query(Tx, <<"SELECT ROW_COUNT()">>, []) of
    {ok, _Columns, [[Count]]} when is_integer(Count) -> Count;
    {ok, _Columns, [[Count]]} when is_binary(Count) -> binary_to_integer(Count);
    _ -> -1
end.

-spec db_utc_seconds(slg_store_api:tx()) -> {ok, non_neg_integer()} | {error, term()}.
db_utc_seconds(Tx) ->
    case slg_store_api:query(Tx,
            <<"SELECT CAST(UNIX_TIMESTAMP(SYSDATE(6)) AS UNSIGNED)">>, []) of
        {ok, _Columns, [[Seconds]]} when is_integer(Seconds), Seconds >= 0 -> {ok, Seconds};
        {ok, _Columns, [[Seconds]]} when is_binary(Seconds) ->
            {ok, binary_to_integer(Seconds)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_world_error:new(internal, march_clock_failed, true)}
    end.

-spec normalize(term(), atom()) -> {ok, map()} | {error, map()}.
normalize({ok, Value}, _Fallback) -> {ok, Value};
normalize({error, #{code := _} = Error}, _Fallback) -> {error, Error};
normalize({error, StoreError}, _Fallback) when is_map(StoreError) ->
    {error, slg_world_error:from_store(StoreError)};
normalize(_Other, Fallback) -> {error, slg_world_error:new(internal, Fallback, true)}.

-spec nullish(term()) -> boolean().
nullish(null) -> true;
nullish(undefined) -> true;
nullish(<<>>) -> true;
nullish(_) -> false.

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).
