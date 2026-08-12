-module(slg_world_map).

%% @doc 坐标、Partition 和地形生成的纯函数边界。
%% SHA-256 输入使用固定宽度整数，避免依赖 phash2 或节点版本造成跨节点地图漂移。

-export([partition_id/4, all_partition_ids/1, view_bounds/4,
    partitions_for_bounds/3, generate_partition/2, validate_partition/3,
    tiles_in_bounds/2]).

-type partition_id() :: {pos_integer(), non_neg_integer(), non_neg_integer()}.
-type bounds() :: #{min_x := non_neg_integer(), min_y := non_neg_integer(),
    max_x := non_neg_integer(), max_y := non_neg_integer()}.

-export_type([partition_id/0, bounds/0]).

-spec partition_id(pos_integer(), integer(), integer(), map()) ->
    {ok, partition_id()} | {error, invalid_coordinate | world_not_found}.
partition_id(WorldId, X, Y, #{world_id := ConfigWorldId, width := Width, height := Height,
        partition_width := PartitionWidth, partition_height := PartitionHeight}) ->
    case WorldId =:= ConfigWorldId of
        false -> {error, world_not_found};
        true when is_integer(X), is_integer(Y), X >= 0, Y >= 0,
                X < Width, Y < Height ->
            {ok, {WorldId, X div PartitionWidth, Y div PartitionHeight}};
        true -> {error, invalid_coordinate}
    end.

-spec all_partition_ids(map()) -> [partition_id()].
all_partition_ids(#{world_id := WorldId, width := Width, height := Height,
        partition_width := PartitionWidth, partition_height := PartitionHeight}) ->
    [{WorldId, PX, PY} || PY <- lists:seq(0, Height div PartitionHeight - 1),
        PX <- lists:seq(0, Width div PartitionWidth - 1)].

-spec view_bounds(integer(), integer(), integer(), map()) ->
    {ok, bounds()} | {error, invalid_coordinate | invalid_view_radius}.
view_bounds(X, Y, Radius, #{width := Width, height := Height,
        max_view_radius := MaxRadius}) when is_integer(Radius), Radius >= 0,
        Radius =< MaxRadius, is_integer(X), is_integer(Y), X >= 0, Y >= 0,
        X < Width, Y < Height ->
    {ok, #{min_x => max(0, X - Radius), min_y => max(0, Y - Radius),
        max_x => min(Width - 1, X + Radius), max_y => min(Height - 1, Y + Radius)}};
view_bounds(X, Y, _Radius, #{width := Width, height := Height})
        when not is_integer(X); not is_integer(Y); X < 0; Y < 0; X >= Width; Y >= Height ->
    {error, invalid_coordinate};
view_bounds(_X, _Y, _Radius, _World) -> {error, invalid_view_radius}.

-spec partitions_for_bounds(pos_integer(), bounds(), map()) -> [partition_id()].
partitions_for_bounds(WorldId, #{min_x := MinX, min_y := MinY,
        max_x := MaxX, max_y := MaxY}, #{partition_width := PartitionWidth,
        partition_height := PartitionHeight}) ->
    [{WorldId, PX, PY} || PY <- lists:seq(MinY div PartitionHeight,
            MaxY div PartitionHeight),
        PX <- lists:seq(MinX div PartitionWidth, MaxX div PartitionWidth)].

-spec generate_partition(partition_id(), map()) -> [map()].
generate_partition({WorldId, PX, PY}, World = #{partition_width := PartitionWidth,
        partition_height := PartitionHeight}) ->
    StartX = PX * PartitionWidth,
    StartY = PY * PartitionHeight,
    [tile(WorldId, X, Y, PX, PY, World)
        || Y <- lists:seq(StartY, StartY + PartitionHeight - 1),
           X <- lists:seq(StartX, StartX + PartitionWidth - 1)].

-spec validate_partition(partition_id(), [map()], map()) -> ok | {error, projection_drift}.
validate_partition(PartitionId, Tiles, World) ->
    Expected = generate_partition(PartitionId, World),
    Canonical = fun(Tile) -> maps:with([world_id, x, y, partition_x, partition_y,
        terrain_type, passable, move_cost, version], Tile) end,
    ActualProjection = [Canonical(Tile) || Tile <- Tiles],
    ExpectedProjection = [Canonical(Tile) || Tile <- Expected],
    case lists:sort(fun tile_before/2, ActualProjection) =:=
            lists:sort(fun tile_before/2, ExpectedProjection) of
        true -> ok;
        false -> {error, projection_drift}
    end.

-spec tiles_in_bounds([map()], bounds()) -> [map()].
tiles_in_bounds(Tiles, #{min_x := MinX, min_y := MinY, max_x := MaxX, max_y := MaxY}) ->
    [Tile || Tile = #{x := X, y := Y} <- Tiles,
        X >= MinX, X =< MaxX, Y >= MinY, Y =< MaxY].

-spec tile(pos_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer(),
    non_neg_integer(), map()) -> map().
tile(WorldId, X, Y, PX, PY, World) ->
    TerrainType = terrain_type(WorldId, X, Y, World),
    Rule = maps:get(TerrainType, maps:get(terrain_rules, World)),
    #{world_id => WorldId, x => X, y => Y, partition_x => PX, partition_y => PY,
        terrain_type => TerrainType, passable => maps:get(<<"passable">>, Rule),
        move_cost => maps:get(<<"move_cost">>, Rule), version => 1}.

-spec terrain_type(pos_integer(), non_neg_integer(), non_neg_integer(), map()) -> binary().
terrain_type(_WorldId, X, Y, World) ->
    case protected_spawn_tile(X, Y, World) of
        true -> <<"plain">>;
        false -> hashed_terrain(X, Y, World)
    end.

-spec hashed_terrain(non_neg_integer(), non_neg_integer(), map()) -> binary().
hashed_terrain(X, Y, #{world_id := WorldId, terrain_seed := Seed,
        terrain_distribution := Distribution}) ->
    <<Score:32/unsigned-big, _/binary>> = crypto:hash(sha256,
        <<Seed:64/unsigned-big, WorldId:64/unsigned-big,
            X:32/unsigned-big, Y:32/unsigned-big>>),
    Bucket = Score rem 100,
    Plain = maps:get(<<"plain">>, Distribution),
    Forest = maps:get(<<"forest">>, Distribution),
    Mountain = maps:get(<<"mountain">>, Distribution),
    if
        Bucket < Plain -> <<"plain">>;
        Bucket < Plain + Forest -> <<"forest">>;
        Bucket < Plain + Forest + Mountain -> <<"mountain">>;
        true -> <<"water">>
    end.

%% 注册切片已经按 margin/spacing 分配出生点；地图生成必须保证所有可能出生点及初始领地
%% 可通行，否则两个独立领域会对同一坐标给出矛盾结论。
-spec protected_spawn_tile(non_neg_integer(), non_neg_integer(), map()) -> boolean().
protected_spawn_tile(X, Y, #{width := Width, height := Height, spawn_margin := Margin,
        spawn_spacing := Spacing, territory_radius := Radius}) ->
    protected_axis(X, Width, Margin, Spacing, Radius)
        andalso protected_axis(Y, Height, Margin, Spacing, Radius).

-spec protected_axis(non_neg_integer(), pos_integer(), non_neg_integer(), pos_integer(),
    non_neg_integer()) -> boolean().
protected_axis(Coordinate, Size, Margin, Spacing, Radius) ->
    Count = ((Size - Margin - 1 - Margin) div Spacing) + 1,
    Last = Margin + (Count - 1) * Spacing,
    case Coordinate of
        Value when Value < Margin -> Margin - Value =< Radius;
        Value when Value > Last -> Value - Last =< Radius;
        Value ->
            Remainder = (Value - Margin) rem Spacing,
            min(Remainder, Spacing - Remainder) =< Radius
    end.

-spec tile_before(map(), map()) -> boolean().
tile_before(#{x := X1, y := Y1}, #{x := X2, y := Y2}) ->
    {Y1, X1} < {Y2, X2}.
