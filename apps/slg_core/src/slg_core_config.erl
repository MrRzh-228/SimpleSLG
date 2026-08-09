-module(slg_core_config).

%% @doc 读取并校验版本化游戏配置，以 persistent_term 发布节点内只读快照。
%% 配置文件是可重建输入，persistent_term 不是业务权威存储，也不用于高频更新。

-export([load/1, validate/1, get/0, get/1, version/0, put/1, erase/0]).

-type config() :: map().
-type validation_error() :: #{path := [binary()], reason := atom()}.

-export_type([config/0, validation_error/0]).

-define(KEY, {?MODULE, current}).

-spec load(file:filename_all()) -> {ok, config()} | {error, term()}.
load(Path) ->
    case file:read_file(Path) of
        {ok, Binary} ->
            try json:decode(Binary) of
                Config when is_map(Config) ->
                    case validate(Config) of
                        ok -> {ok, Config};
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
    Errors = lists:append([
        exact_integer(Config, [<<"schema_version">>], 1),
        non_empty_binary(Config, [<<"game_version">>]),
        positive_integer(Config, [<<"world">>, <<"width">>]),
        positive_integer(Config, [<<"world">>, <<"height">>]),
        positive_integer(Config, [<<"world">>, <<"partition_width">>]),
        positive_integer(Config, [<<"world">>, <<"partition_height">>]),
        resource_types(Config)
    ]),
    case Errors of
        [] -> validate_partitioning(Config);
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

-spec validate_partitioning(map()) -> ok | {error, [validation_error()]}.
validate_partitioning(Config) ->
    %% 首版要求世界尺寸能被 Partition 尺寸整除，保证坐标到逻辑分区的映射没有残缺边界。
    World = maps:get(<<"world">>, Config),
    Width = maps:get(<<"width">>, World),
    Height = maps:get(<<"height">>, World),
    PartitionWidth = maps:get(<<"partition_width">>, World),
    PartitionHeight = maps:get(<<"partition_height">>, World),
    Errors0 = case Width rem PartitionWidth of
        0 -> [];
        _ -> [validation_error([<<"world">>, <<"partition_width">>], not_divisor)]
    end,
    Errors = case Height rem PartitionHeight of
        0 -> Errors0;
        _ -> [validation_error([<<"world">>, <<"partition_height">>], not_divisor) | Errors0]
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
