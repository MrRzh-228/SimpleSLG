-module(slg_world_api).

%% @doc 世界领域公开 facade。调用方只携带稳定世界与坐标，不能依赖 Partition PID
%% 或内部消息形状；第 10 周加入 lease 后，本接口仍保持不变。

-export([health/0, get_map_view/4]).

-spec health() -> map().
health() ->
    Bootstrap = try slg_world_bootstrap:status()
    catch _:_ -> #{status => unavailable}
    end,
    Ready = maps:get(status, Bootstrap, unavailable) =:= ready,
    (slg_core_api:health())#{application => slg_world, ready => Ready,
        bootstrap => Bootstrap,
        partition_count => safe_partition_count()}.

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
                        {ok, Tiles} -> {ok, Bounds#{world_id => WorldId,
                            center_x => CenterX, center_y => CenterY,
                            tiles => lists:sort(fun tile_before/2, Tiles)}};
                        {error, _} -> failure(retryable, partition_unavailable, true)
                    end;
                false -> failure(retryable, world_bootstrapping, true)
            end;
        {error, invalid_coordinate} -> failure(validation, invalid_coordinate, false);
        {error, invalid_view_radius} -> failure(validation, invalid_view_radius, false)
    end.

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
