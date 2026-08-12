-module(slg_world_repository).

%% @doc 世界地图 MySQL adapter。初始化允许进程中断后重试：先补齐缺失行，再逐 Partition
%% 读取并与确定性生成结果比对；配置漂移时拒绝启动，不能静默改写已发布地形。

-export([load_or_seed/1]).

-define(BATCH_SIZE, 256).

-spec load_or_seed(map()) -> {ok, [{slg_world_map:partition_id(), [map()]}]} |
    {error, term()}.
load_or_seed(World) ->
    case ensure_world(World) of
        ok ->
            case ensure_tile_rows(World) of
                ok -> load_partitions(slg_world_map:all_partition_ids(World), World, []);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec ensure_world(map()) -> ok | {error, term()}.
ensure_world(#{world_id := WorldId, world_name := Name, width := Width, height := Height}) ->
    Insert = <<"INSERT INTO worlds (id, world_name, width, height) VALUES (?, ?, ?, ?) "
        "ON DUPLICATE KEY UPDATE id = VALUES(id)">>,
    case slg_store_api:query(Insert, [WorldId, Name, Width, Height]) of
        ok -> verify_world(WorldId, Name, Width, Height);
        {error, Reason} -> {error, Reason}
    end.

-spec verify_world(pos_integer(), binary(), pos_integer(), pos_integer()) -> ok | {error, term()}.
verify_world(WorldId, Name, Width, Height) ->
    case slg_store_api:query(
            <<"SELECT world_name, width, height FROM worlds WHERE id = ?">>, [WorldId]) of
        {ok, _Columns, [[StoredName, Width, Height]]} ->
            case to_binary(StoredName) =:= Name of
                true -> ok;
                false -> {error, world_config_drift}
            end;
        {ok, _Columns, _Rows} -> {error, world_config_drift};
        {error, Reason} -> {error, Reason}
    end.

-spec ensure_tile_rows(map()) -> ok | {error, term()}.
ensure_tile_rows(World = #{world_id := WorldId, width := Width, height := Height}) ->
    Expected = Width * Height,
    case slg_store_api:query(<<"SELECT COUNT(*) FROM tiles WHERE world_id = ?">>, [WorldId]) of
        {ok, _Columns, [[Expected]]} -> ok;
        {ok, _Columns, [[Count]]} when is_integer(Count), Count < Expected ->
            seed_partitions(slg_world_map:all_partition_ids(World), World);
        {ok, _Columns, _Rows} -> {error, tile_count_drift};
        {error, Reason} -> {error, Reason}
    end.

-spec seed_partitions([slg_world_map:partition_id()], map()) -> ok | {error, term()}.
seed_partitions([], _World) -> ok;
seed_partitions([PartitionId | Rest], World) ->
    Tiles = slg_world_map:generate_partition(PartitionId, World),
    case insert_batches(Tiles) of
        ok -> seed_partitions(Rest, World);
        {error, Reason} -> {error, Reason}
    end.

-spec insert_batches([map()]) -> ok | {error, term()}.
insert_batches([]) -> ok;
insert_batches(Tiles) ->
    {Batch, Rest} = lists:split(min(?BATCH_SIZE, length(Tiles)), Tiles),
    Placeholders = lists:join($,, lists:duplicate(length(Batch), <<"(?,?,?,?,?,?,?,?)">>)),
    Sql = iolist_to_binary([<<"INSERT IGNORE INTO tiles "
        "(world_id, x, y, partition_x, partition_y, terrain_type, passable, move_cost) "
        "VALUES ">>, Placeholders]),
    Params = lists:append([tile_params(Tile) || Tile <- Batch]),
    case slg_store_api:query(Sql, Params) of
        ok -> insert_batches(Rest);
        {error, Reason} -> {error, Reason}
    end.

-spec tile_params(map()) -> [term()].
tile_params(#{world_id := WorldId, x := X, y := Y, partition_x := PX,
        partition_y := PY, terrain_type := TerrainType, passable := Passable,
        move_cost := MoveCost}) ->
    [WorldId, X, Y, PX, PY, TerrainType, boolean_integer(Passable), MoveCost].

-spec load_partitions([slg_world_map:partition_id()], map(),
    [{slg_world_map:partition_id(), [map()]}]) ->
    {ok, [{slg_world_map:partition_id(), [map()]}]} | {error, term()}.
load_partitions([], _World, Acc) -> {ok, lists:reverse(Acc)};
load_partitions([PartitionId = {WorldId, PX, PY} | Rest], World, Acc) ->
    Sql = <<"SELECT world_id, x, y, partition_x, partition_y, terrain_type, "
        "passable, move_cost, version FROM tiles "
        "WHERE world_id = ? AND partition_x = ? AND partition_y = ? ORDER BY y, x">>,
    case slg_store_api:query(Sql, [WorldId, PX, PY]) of
        {ok, _Columns, Rows} ->
            Tiles = [row_to_tile(Row) || Row <- Rows],
            case slg_world_map:validate_partition(PartitionId, Tiles, World) of
                ok -> load_partitions(Rest, World, [{PartitionId, Tiles} | Acc]);
                {error, Reason} -> {error, {PartitionId, Reason}}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec row_to_tile([term()]) -> map().
row_to_tile([WorldId, X, Y, PX, PY, TerrainType, Passable, MoveCost, Version]) ->
    #{world_id => WorldId, x => X, y => Y, partition_x => PX, partition_y => PY,
        terrain_type => to_binary(TerrainType), passable => Passable =:= 1,
        move_cost => MoveCost, version => Version}.

-spec boolean_integer(boolean()) -> 0 | 1.
boolean_integer(true) -> 1;
boolean_integer(false) -> 0.

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).
