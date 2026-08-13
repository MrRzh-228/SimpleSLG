-module(slg_core_config).

%% @doc 读取并校验版本化游戏配置，以 persistent_term 发布节点内只读快照。
%% 配置文件是可重建输入，persistent_term 不是业务权威存储，也不用于高频更新。

-export([load/1, validate/1, get/0, get/1, version/0, put/1, erase/0]).

-type config() :: map().
-type validation_error() :: #{path := [binary()], reason := atom()}.

-export_type([config/0, validation_error/0]).

-define(KEY, {?MODULE, current}).
%% gpb 对 map 字段使用 tagged tuple 的实际编码已由协议边界测试度量：radius=17
%% 最多返回 35*35=1225 个最坏 TileSnapshot，连同 64-byte correlation_id/
%% command_id 的 Envelope 仍小于 65536 bytes；radius=18 的 1369 个最坏 tile
%% 已会使 payload 超限，因此配置必须 fail closed。
-define(MAX_VIEW_RADIUS, 17).

-spec load(file:filename_all()) -> {ok, config()} | {error, term()}.
load(Path) ->
    case file:read_file(Path) of
        {ok, Binary} ->
            try json:decode(Binary) of
                Config when is_map(Config) ->
                    CompatibleConfig = compatible_config(Config),
                    case validate(CompatibleConfig) of
                        ok -> {ok, CompatibleConfig};
                        {error, Errors} -> {error, {invalid_config, Errors}}
                    end;
                _ ->
                    {error, {invalid_config, [validation_error([], expected_object)]}}
            catch
                error:Reason -> {error, {invalid_json, Reason}}
            end;
        {error, Reason} ->
            {error, {read_failed, Reason}}
    end.

-spec validate(term()) -> ok | {error, [validation_error()]}.
validate(Config) when is_map(Config) ->
    CompatibleConfig = compatible_config(Config),
    Errors = lists:append([
        exact_integer(CompatibleConfig, [<<"schema_version">>], 1),
        non_empty_binary(CompatibleConfig, [<<"game_version">>]),
        positive_integer(CompatibleConfig, [<<"world">>, <<"default_world_id">>]),
        non_empty_binary(CompatibleConfig, [<<"world">>, <<"default_world_name">>]),
        positive_integer(CompatibleConfig, [<<"world">>, <<"width">>]),
        positive_integer(CompatibleConfig, [<<"world">>, <<"height">>]),
        positive_integer(CompatibleConfig, [<<"world">>, <<"partition_width">>]),
        positive_integer(CompatibleConfig, [<<"world">>, <<"partition_height">>]),
        bounded_positive_integer(CompatibleConfig,
            [<<"world">>, <<"max_view_radius">>], ?MAX_VIEW_RADIUS),
        non_negative_integer(CompatibleConfig, [<<"world">>, <<"spawn_margin">>]),
        positive_integer(CompatibleConfig, [<<"world">>, <<"spawn_spacing">>]),
        exact_integer(CompatibleConfig, [<<"world">>, <<"territory_radius">>], 1),
        terrain(CompatibleConfig),
        resource_types(CompatibleConfig),
        initial_resources(CompatibleConfig),
        non_empty_binary(CompatibleConfig, [<<"registration">>, <<"city_name">>]),
        non_negative_integer(CompatibleConfig,
            [<<"registration">>, <<"initial_troop_units">>]),
        initial_buildings(CompatibleConfig),
        building_upgrades(CompatibleConfig),
        world_buildings(CompatibleConfig),
        marching(CompatibleConfig)
    ]),
    case Errors of
        [] -> validate_partitioning(CompatibleConfig);
        _ -> {error, Errors}
    end;
validate(_Config) ->
    {error, [validation_error([], expected_object)]}.

-spec get() -> config().
get() -> persistent_term:get(?KEY).

-spec get([binary()]) -> term().
get(Path) -> value_at(persistent_term:get(?KEY), Path).

-spec version() -> pos_integer().
version() -> maps:get(<<"schema_version">>, persistent_term:get(?KEY)).

-spec put(config()) -> ok.
put(Config) -> persistent_term:put(?KEY, Config).

-spec erase() -> boolean().
erase() -> persistent_term:erase(?KEY).

%% schema_version=1 已经发布，旧文件没有地图视野和地形字段。兼容默认值必须在统一
%% 校验前补齐并由 load/1 返回，确保所有节点使用同一快照，而不是各业务进程自行猜测。
-spec compatible_config(map()) -> map().
compatible_config(Config = #{<<"schema_version">> := 1, <<"world">> := World})
        when is_map(World) ->
    Terrain = #{<<"seed">> => 0,
        <<"distribution">> => #{<<"plain">> => 70, <<"forest">> => 20,
            <<"mountain">> => 7, <<"water">> => 3},
        <<"rules">> => #{
            <<"plain">> => #{<<"passable">> => true, <<"move_cost">> => 1},
            <<"forest">> => #{<<"passable">> => true, <<"move_cost">> => 2},
            <<"mountain">> => #{<<"passable">> => false, <<"move_cost">> => 0},
            <<"water">> => #{<<"passable">> => false, <<"move_cost">> => 0}}},
    Fort = #{<<"duration_seconds">> => 120,
        <<"cost">> => #{<<"wood">> => 200, <<"stone">> => 200}},
    Marching = #{<<"speed_units_per_second">> => 1,
        <<"max_search_nodes">> => 4096, <<"max_path_length">> => 512},
    Config#{<<"world">> := World#{
        <<"max_view_radius">> => maps:get(<<"max_view_radius">>, World, 16),
        <<"terrain">> => maps:get(<<"terrain">>, World, Terrain)},
        <<"world_buildings">> => maps:get(<<"world_buildings">>, Config,
            #{<<"fort">> => Fort}),
        <<"marching">> => maps:get(<<"marching">>, Config, Marching)};
compatible_config(Config) -> Config.

-spec exact_integer(map(), [binary()], integer()) -> [validation_error()].
exact_integer(Config, Path, Expected) ->
    case value_at(Config, Path) of
        Expected -> [];
        _ -> [validation_error(Path, unsupported_value)]
    end.

-spec non_empty_binary(map(), [binary()]) -> [validation_error()].
non_empty_binary(Config, Path) ->
    case value_at(Config, Path) of
        Value when is_binary(Value), byte_size(Value) > 0 -> [];
        _ -> [validation_error(Path, expected_non_empty_string)]
    end.

-spec positive_integer(map(), [binary()]) -> [validation_error()].
positive_integer(Config, Path) ->
    case value_at(Config, Path) of
        Value when is_integer(Value), Value > 0 -> [];
        _ -> [validation_error(Path, expected_positive_integer)]
    end.

-spec bounded_positive_integer(map(), [binary()], pos_integer()) -> [validation_error()].
bounded_positive_integer(Config, Path, Maximum) ->
    case value_at(Config, Path) of
        Value when is_integer(Value), Value > 0, Value =< Maximum -> [];
        Value when is_integer(Value), Value > Maximum ->
            [validation_error(Path, exceeds_protocol_size_limit)];
        _ -> [validation_error(Path, expected_positive_integer)]
    end.

-spec non_negative_integer(map(), [binary()]) -> [validation_error()].
non_negative_integer(Config, Path) ->
    case value_at(Config, Path) of
        Value when is_integer(Value), Value >= 0 -> [];
        _ -> [validation_error(Path, expected_non_negative_integer)]
    end.

-spec resource_types(map()) -> [validation_error()].
resource_types(Config) ->
    Path = [<<"resources">>, <<"types">>],
    case value_at(Config, Path) of
        Values when is_list(Values), Values =/= [] ->
            case lists:all(fun is_non_empty_binary/1, Values)
                andalso length(lists:usort(Values)) =:= length(Values) of
                true -> [];
                false -> [validation_error(Path, invalid_resource_types)]
            end;
        _ ->
            [validation_error(Path, invalid_resource_types)]
    end.

-spec initial_resources(map()) -> [validation_error()].
initial_resources(Config) ->
    Types = value_at(Config, [<<"resources">>, <<"types">>]),
    Initial = value_at(Config, [<<"resources">>, <<"initial">>]),
    case is_list(Types) andalso is_map(Initial) andalso
            lists:sort(Types) =:= lists:sort(maps:keys(Initial)) andalso
            lists:all(fun(Type) -> valid_initial_resource(maps:get(Type, Initial)) end, Types) of
        true -> [];
        false -> [validation_error([<<"resources">>, <<"initial">>],
            invalid_initial_resources)]
    end.

-spec valid_initial_resource(term()) -> boolean().
valid_initial_resource(#{<<"amount">> := Amount, <<"capacity">> := Capacity,
        <<"rate_per_second">> := Rate}) ->
    is_integer(Amount) andalso Amount >= 0 andalso
    is_integer(Capacity) andalso Capacity >= Amount andalso
    is_integer(Rate) andalso Rate >= 0;
valid_initial_resource(_Resource) -> false.

-spec initial_buildings(map()) -> [validation_error()].
initial_buildings(Config) ->
    Path = [<<"registration">>, <<"buildings">>],
    case value_at(Config, Path) of
        Buildings when is_list(Buildings), Buildings =/= [] ->
            Slots = [maps:get(<<"slot">>, Building, undefined) || Building <- Buildings,
                is_map(Building)],
            Valid = length(Slots) =:= length(Buildings) andalso
                length(Slots) =:= length(lists:usort(Slots)) andalso
                lists:all(fun valid_initial_building/1, Buildings),
            case Valid of
                true -> [];
                false -> [validation_error(Path, invalid_initial_buildings)]
            end;
        _ -> [validation_error(Path, invalid_initial_buildings)]
    end.

-spec valid_initial_building(term()) -> boolean().
valid_initial_building(#{<<"slot">> := Slot, <<"type">> := Type, <<"level">> := Level}) ->
    is_integer(Slot) andalso Slot > 0 andalso Slot =< 65535 andalso
    is_non_empty_binary(Type) andalso byte_size(Type) =< 32 andalso
    is_integer(Level) andalso Level > 0;
valid_initial_building(_Building) -> false.

%% 建筑数值属于版本化数据，不在玩家 callback 中推导或硬编码。每种初始建筑必须恰有
%% 一条升级规则，保证注册配置与后续升级状态机不会分叉。
-spec building_upgrades(map()) -> [validation_error()].
building_upgrades(Config) ->
    Path = [<<"building_upgrades">>],
    case value_at(Config, Path) of
        #{<<"max_level">> := MaxLevel, <<"rules">> := Rules} when is_integer(MaxLevel),
                MaxLevel > 1, is_map(Rules) ->
            Types = [maps:get(<<"type">>, Building) || Building <-
                value_at(Config, [<<"registration">>, <<"buildings">>]), is_map(Building)],
            case lists:all(fun(Type) -> valid_upgrade_rule(maps:get(Type, Rules, undefined)) end,
                    Types) of
                true -> [];
                false -> [validation_error(Path, invalid_building_upgrades)]
            end;
        _ -> [validation_error(Path, invalid_building_upgrades)]
    end.

-spec valid_upgrade_rule(term()) -> boolean().
valid_upgrade_rule(#{<<"duration_seconds">> := Duration, <<"cost">> := Cost,
        <<"rate_delta">> := RateDelta, <<"capacity_delta">> := CapacityDelta}) ->
    is_integer(Duration) andalso Duration > 0 andalso valid_resource_delta(Cost, false) andalso
        valid_resource_delta(RateDelta, true) andalso valid_resource_delta(CapacityDelta, true);
valid_upgrade_rule(_Rule) -> false.

-spec valid_resource_delta(term(), boolean()) -> boolean().
valid_resource_delta(Map, AllowEmpty) when is_map(Map) ->
    (AllowEmpty orelse map_size(Map) > 0) andalso
        lists:all(fun({Type, Value}) -> is_non_empty_binary(Type) andalso
            is_integer(Value) andalso Value >= 0 end, maps:to_list(Map));
valid_resource_delta(_Map, _AllowEmpty) -> false.

%% 世界建筑平衡数值和城市升级一样属于版本化配置；首版只接受 fort，避免 transport
%% 或 task payload 擅自引入未发布建筑类型与时长。
-spec world_buildings(map()) -> [validation_error()].
world_buildings(Config) ->
    Path = [<<"world_buildings">>],
    case value_at(Config, Path) of
        #{<<"fort">> := #{<<"duration_seconds">> := Duration, <<"cost">> := Cost}} = Rules
                when map_size(Rules) =:= 1, is_integer(Duration), Duration > 0 ->
            ResourceTypes = value_at(Config, [<<"resources">>, <<"types">>]),
            case valid_resource_delta(Cost, false) andalso is_list(ResourceTypes)
                    andalso lists:all(fun(Type) -> lists:member(Type, ResourceTypes) end,
                        maps:keys(Cost)) of
                true -> [];
                false -> [validation_error(Path, invalid_world_buildings)]
            end;
        _ -> [validation_error(Path, invalid_world_buildings)]
    end.

%% A* 上限是拒绝复杂路径与保护 worker/mailbox 容量的安全边界，不是客户端提示值。
-spec marching(map()) -> [validation_error()].
marching(Config) ->
    Path = [<<"marching">>],
    case value_at(Config, Path) of
        #{<<"speed_units_per_second">> := Speed, <<"max_search_nodes">> := Search,
                <<"max_path_length">> := Length} when is_integer(Speed), Speed > 0,
                Speed =< 1000, is_integer(Search), Search >= 64, Search =< 65536,
                is_integer(Length), Length >= 2, Length =< 4096 -> [];
        _ -> [validation_error(Path, invalid_marching)]
    end.

%% 地形分布与移动规则属于版本化数值；这里只校验完整性和不变量，不在地图进程中
%% 隐式补默认值，避免不同节点生成不同的权威投影。
-spec terrain(map()) -> [validation_error()].
terrain(Config) ->
    Path = [<<"world">>, <<"terrain">>],
    Types = [<<"plain">>, <<"forest">>, <<"mountain">>, <<"water">>],
    case value_at(Config, Path) of
        #{<<"seed">> := Seed, <<"distribution">> := Distribution,
                <<"rules">> := Rules} when is_integer(Seed), Seed >= 0,
                is_map(Distribution), is_map(Rules) ->
            DistributionValid = lists:sort(maps:keys(Distribution)) =:= lists:sort(Types)
                andalso lists:all(fun(Type) ->
                    Value = maps:get(Type, Distribution),
                    is_integer(Value) andalso Value >= 0
                end, Types)
                andalso lists:sum(maps:values(Distribution)) =:= 100,
            RulesValid = valid_terrain_rules(Rules),
            case DistributionValid andalso RulesValid of
                true -> [];
                false -> [validation_error(Path, invalid_terrain)]
            end;
        _ -> [validation_error(Path, invalid_terrain)]
    end.

-spec valid_terrain_rules(map()) -> boolean().
valid_terrain_rules(#{
        <<"plain">> := #{<<"passable">> := true, <<"move_cost">> := 1},
        <<"forest">> := #{<<"passable">> := true, <<"move_cost">> := 2},
        <<"mountain">> := #{<<"passable">> := false, <<"move_cost">> := 0},
        <<"water">> := #{<<"passable">> := false, <<"move_cost">> := 0}} = Rules) ->
    map_size(Rules) =:= 4;
valid_terrain_rules(_Rules) -> false.

-spec validate_partitioning(map()) -> ok | {error, [validation_error()]}.
validate_partitioning(Config) ->
    %% 首版要求世界尺寸能被 Partition 尺寸整除，保证坐标到逻辑分区的映射没有残缺边界。
    World = maps:get(<<"world">>, Config),
    Width = maps:get(<<"width">>, World),
    Height = maps:get(<<"height">>, World),
    PartitionWidth = maps:get(<<"partition_width">>, World),
    PartitionHeight = maps:get(<<"partition_height">>, World),
    SpawnMargin = maps:get(<<"spawn_margin">>, World),
    SpawnSpacing = maps:get(<<"spawn_spacing">>, World),
    TerritoryRadius = maps:get(<<"territory_radius">>, World),
    Errors0 = case Width rem PartitionWidth of
        0 -> [];
        _ -> [validation_error([<<"world">>, <<"partition_width">>], not_divisor)]
    end,
    Errors1 = case Height rem PartitionHeight of
        0 -> Errors0;
        _ -> [validation_error([<<"world">>, <<"partition_height">>], not_divisor) | Errors0]
    end,
    MinimumSpacing = TerritoryRadius * 2 + 1,
    Errors2 = case SpawnSpacing >= MinimumSpacing of
        true -> Errors1;
        false -> [validation_error([<<"world">>, <<"spawn_spacing">>],
            overlaps_initial_territory) | Errors1]
    end,
    Errors = case SpawnMargin >= TerritoryRadius andalso
            Width > SpawnMargin * 2 andalso Height > SpawnMargin * 2 of
        true -> Errors2;
        false -> [validation_error([<<"world">>, <<"spawn_margin">>],
            invalid_spawn_area) | Errors2]
    end,
    case Errors of
        [] -> ok;
        _ -> {error, lists:reverse(Errors)}
    end.

-spec value_at(term(), [binary()]) -> term().
value_at(Value, []) -> Value;
value_at(Map, [Key | Rest]) when is_map(Map) ->
    value_at(maps:get(Key, Map, undefined), Rest);
value_at(_Value, _Path) ->
    undefined.

-spec is_non_empty_binary(term()) -> boolean().
is_non_empty_binary(Value) -> is_binary(Value) andalso byte_size(Value) > 0.

-spec validation_error([binary()], atom()) -> validation_error().
validation_error(Path, Reason) -> #{path => Path, reason => Reason}.
