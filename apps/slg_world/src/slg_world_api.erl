-module(slg_world_api).

%% @doc 世界领域公开 facade。调用方只携带稳定世界与坐标，不能依赖 Partition PID
%% 或内部消息形状；lease 新接口同样只接受稳定 Partition ID、owner incarnation 与 epoch。

-export([health/0, get_map_view/4, start_world_build/2, start_march/2,
    get_world_building_status/2, get_march_status/2, get_task_status/2,
    partition_ownership/1, validate_partition_write/3,
    partition_route/1]).

-spec health() -> map().
health() ->
    Bootstrap = try slg_world_bootstrap:status()
    catch _:_ -> #{status => unavailable}
    end,
    Ready = maps:get(status, Bootstrap, unavailable) =:= ready,
    Lease = slg_world_lease_manager:status(),
    (slg_core_api:health())#{application => slg_world, ready => Ready,
        bootstrap => Bootstrap,
        partition_count => safe_partition_count(), partition_leases => Lease,
        world_commands => slg_world_command_manager:health()}.

%% @doc 认证后的 StartWorldBuild 入口。actor_id 是稳定 player_id；本地 Partition 投影
%% 仅用于 fail-fast，真正授权由 repository 最后一条 INSERT 的 MySQL lease 谓词决定。
-spec start_world_build(pos_integer(), map()) -> {ok, map()} | {error, map()}.
start_world_build(PlayerId, Command = #{world_id := WorldId, x := X, y := Y,
        building_type := BuildingType}) when is_integer(PlayerId), PlayerId > 0 ->
    World = slg_world_config:world(),
    case {slg_world_map:partition_id(WorldId, X, Y, World), slg_world_fort:plan(BuildingType)} of
        {{error, Code}, _} -> failure(validation, Code, false);
        {_, {error, Code}} -> failure(validation, Code, false);
        {{ok, PartitionId}, {ok, Plan}} ->
            case partition_ownership(PartitionId) of
                {ok, #{ownership := write_owner, owner_id := OwnerId, epoch := Epoch}} ->
                    Operation = {start_fort, PlayerId, OwnerId, Epoch, Command,
                        slg_core_api:utc_seconds(), Plan},
                    slg_world_command_manager:submit(Operation);
                _ -> failure(not_owner, partition_not_owner, true)
            end
    end;
start_world_build(_PlayerId, _Command) ->
    failure(validation, invalid_world_build_command, false).

%% @doc StartMarch 先在源 owner 做有界寻路，再由 MySQL 事务重验 troop/target/fence。
%% start 坐标来自请求但只用于一致性校验，客户端无法改写 troop 权威位置。
-spec start_march(pos_integer(), map()) -> {ok, map()} | {error, map()}.
start_march(PlayerId, Command = #{command_id := CommandId,
        correlation_id := CorrelationId, troop_id := TroopId, world_id := WorldId,
        start_x := SX, start_y := SY, target_x := TX, target_y := TY})
        when is_integer(PlayerId), PlayerId > 0, is_binary(CommandId),
        byte_size(CommandId) > 0, is_binary(CorrelationId), byte_size(CorrelationId) > 0,
        is_integer(TroopId), TroopId > 0 ->
    World = slg_world_config:world(),
    case {slg_world_map:partition_id(WorldId, SX, SY, World),
            slg_world_map:partition_id(WorldId, TX, TY, World)} of
        {{ok, SourcePartition}, {ok, _TargetPartition}} ->
            case partition_ownership(SourcePartition) of
                {ok, #{ownership := write_owner, owner_id := OwnerId, epoch := Epoch}} ->
                    %% terrain I/O 与 A* 也进入 command manager 配额，防止绕过 worker/mailbox 上限。
                    slg_world_command_manager:submit({plan_start_march, PlayerId,
                        OwnerId, Epoch, Command, slg_core_api:utc_seconds()});
                _ -> failure(not_owner, partition_not_owner, true)
            end;
        {{error, Code}, _} -> failure(validation, Code, false);
        {_, {error, Code}} -> failure(validation, Code, false)
    end;
start_march(_PlayerId, _Command) -> failure(validation, invalid_march_command, false).

%% @doc 认证玩家按稳定 ID 查询自己的世界建筑；只读路径直接读取 MySQL，
%% 不要求当前 Partition owner 在线，也不会把其他玩家对象是否存在泄露给调用方。
-spec get_world_building_status(pos_integer(), pos_integer()) ->
    {ok, map()} | {error, map()}.
get_world_building_status(PlayerId, BuildingId) ->
    slg_world_status_repository:world_building(PlayerId, BuildingId).

%% @doc 行军完成后记录仍保留在 MySQL，网页客户端可轮询同一 march_id 观察状态收敛。
-spec get_march_status(pos_integer(), pos_integer()) -> {ok, map()} | {error, map()}.
get_march_status(PlayerId, MarchId) ->
    slg_world_status_repository:march(PlayerId, MarchId).

%% @doc 仅查询属于认证玩家 world_building/march 聚合的任务；不暴露 claim owner、
%% 内部 last_error 或 payload，避免把 scheduler 与数据库实现细节泄露给客户端。
-spec get_task_status(pos_integer(), binary()) -> {ok, map()} | {error, map()}.
get_task_status(PlayerId, TaskId) ->
    slg_world_status_repository:task(PlayerId, TaskId).

%% @doc 返回节点内可重建投影，不把 PID 暴露给调用方；MySQL/Redis 路由另走稳定 facade。
-spec partition_ownership(slg_world_map:partition_id()) ->
    {ok, map()} | {error, map()}.
partition_ownership(PartitionId) ->
    case slg_world_partition_sup:partition_pid(PartitionId) of
        {ok, Pid} ->
            try {ok, slg_world_partition:ownership(Pid)}
            catch exit:_ -> failure(retryable, partition_unavailable, true)
            end;
        {error, unavailable} -> failure(retryable, partition_unavailable, true)
    end.

%% @doc 第 10 周的无副作用写边界：先做本节点 fail-fast，再由 MySQL 行锁验证 owner/epoch。
%% 第 11 周领域事务仍必须在最终 UPDATE 上重复相同 fencing，不能把本函数当提交凭证。
-spec validate_partition_write(slg_world_map:partition_id(), binary(),
    pos_integer()) -> {ok, pos_integer()} | {error, map()}.
validate_partition_write(PartitionId, OwnerId, Epoch) ->
    case slg_world_partition_sup:partition_pid(PartitionId) of
        {ok, Pid} ->
            case slg_world_partition:authorize_write(Pid, OwnerId, Epoch) of
                ok -> slg_store_api:partition_write_fence(PartitionId, OwnerId, Epoch);
                {error, Error} -> {error, Error}
            end;
        {error, unavailable} -> failure(retryable, partition_unavailable, true)
    end.

-spec partition_route(slg_world_map:partition_id()) -> {ok, map()} | {error, map()}.
partition_route(PartitionId) -> slg_store_api:partition_route(PartitionId).

-spec get_map_view(pos_integer(), integer(), integer(), integer()) ->
    {ok, map()} | {error, map()}.
get_map_view(WorldId, CenterX, CenterY, Radius) ->
    World = slg_world_config:world(),
    case WorldId =:= maps:get(world_id, World) of
        false -> failure(validation, world_not_found, false);
        true -> get_validated_view(WorldId, CenterX, CenterY, Radius, World)
    end.

-spec get_validated_view(pos_integer(), integer(), integer(), integer(), map()) ->
    {ok, map()} | {error, map()}.
get_validated_view(WorldId, CenterX, CenterY, Radius, World) ->
    case slg_world_map:view_bounds(CenterX, CenterY, Radius, World) of
        {ok, Bounds} ->
            case bootstrap_ready() of
                true ->
                    PartitionIds = slg_world_map:partitions_for_bounds(WorldId, Bounds, World),
                    case collect_tiles(PartitionIds, Bounds, []) of
                        {ok, Tiles} -> add_map_buildings(WorldId, CenterX, CenterY,
                            Bounds, lists:sort(fun tile_before/2, Tiles));
                        {error, _} -> failure(retryable, partition_unavailable, true)
                    end;
                false -> failure(retryable, world_bootstrapping, true)
            end;
        {error, invalid_coordinate} -> failure(validation, invalid_coordinate, false);
        {error, invalid_view_radius} -> failure(validation, invalid_view_radius, false)
    end.

%% 占用漏画会让客户端把地块误判为空闲，因此存储暂不可用时明确失败并让客户端重试，
%% 不能把错误静默降级为空 buildings；开始建造仍由 MySQL 唯一键作最终并发裁决。
-spec add_map_buildings(pos_integer(), integer(), integer(), slg_world_map:bounds(), [map()]) ->
    {ok, map()} | {error, map()}.
add_map_buildings(WorldId, CenterX, CenterY,
        Bounds = #{min_x := MinX, min_y := MinY, max_x := MaxX, max_y := MaxY}, Tiles) ->
    case slg_world_config:bootstrap_mode() of
        %% generated 是无外部存储的确定性测试模式；它没有可查询的建筑权威表。
        generated -> map_view(WorldId, CenterX, CenterY, Bounds, Tiles, []);
        persistent ->
            case slg_world_build_repository:map_buildings_in_rect(
                    WorldId, MinX, MinY, MaxX, MaxY) of
                {ok, Buildings} ->
                    map_view(WorldId, CenterX, CenterY, Bounds, Tiles, Buildings);
                {error, _} -> failure(retryable, world_store_unavailable, true)
            end
    end.

-spec map_view(pos_integer(), integer(), integer(), slg_world_map:bounds(), [map()], [map()]) ->
    {ok, map()}.
map_view(WorldId, CenterX, CenterY, Bounds, Tiles, Buildings) ->
    {ok, Bounds#{world_id => WorldId, center_x => CenterX, center_y => CenterY,
        tiles => Tiles, buildings => Buildings}}.

-spec collect_tiles([slg_world_map:partition_id()], slg_world_map:bounds(), [[map()]]) ->
    {ok, [map()]} | {error, unavailable}.
collect_tiles([], _Bounds, Acc) -> {ok, lists:append(lists:reverse(Acc))};
collect_tiles([PartitionId | Rest], Bounds, Acc) ->
    case slg_world_partition_sup:partition_pid(PartitionId) of
        {ok, Pid} ->
            try slg_world_partition:view(Pid, Bounds) of
                {ok, Tiles} -> collect_tiles(Rest, Bounds, [Tiles | Acc])
            catch
                exit:_ -> {error, unavailable}
            end;
        {error, unavailable} -> {error, unavailable}
    end.

-spec bootstrap_ready() -> boolean().
bootstrap_ready() ->
    try slg_world_bootstrap:status() of
        #{status := ready} -> true;
        _ -> false
    catch _:_ -> false
    end.

-spec safe_partition_count() -> non_neg_integer().
safe_partition_count() ->
    try slg_world_partition_sup:partition_count()
    catch _:_ -> 0
    end.

-spec tile_before(map(), map()) -> boolean().
tile_before(#{x := X1, y := Y1}, #{x := X2, y := Y2}) -> {Y1, X1} < {Y2, X2}.

-spec failure(atom(), atom(), boolean()) -> {error, map()}.
failure(Class, Code, Retryable) ->
    {error, #{class => Class, code => Code, retryable => Retryable}}.
