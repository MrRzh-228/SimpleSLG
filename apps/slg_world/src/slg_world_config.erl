-module(slg_world_config).

%% @doc 世界地图只读取版本化配置，并在此转换为领域使用的稳定键。
%% Partition 映射参数一旦产生持久地块就不能原地修改，变更必须通过后续 migration 演进。

-export([world/0, bootstrap_mode/0, bootstrap_retry_ms/0]).

-spec world() -> map().
world() ->
    Config = slg_core_config:get([<<"world">>]),
    Terrain = maps:get(<<"terrain">>, Config),
    #{world_id => maps:get(<<"default_world_id">>, Config),
        world_name => maps:get(<<"default_world_name">>, Config),
        width => maps:get(<<"width">>, Config),
        height => maps:get(<<"height">>, Config),
        partition_width => maps:get(<<"partition_width">>, Config),
        partition_height => maps:get(<<"partition_height">>, Config),
        max_view_radius => maps:get(<<"max_view_radius">>, Config),
        spawn_margin => maps:get(<<"spawn_margin">>, Config),
        spawn_spacing => maps:get(<<"spawn_spacing">>, Config),
        territory_radius => maps:get(<<"territory_radius">>, Config),
        terrain_seed => maps:get(<<"seed">>, Terrain),
        terrain_distribution => maps:get(<<"distribution">>, Terrain),
        terrain_rules => maps:get(<<"rules">>, Terrain)}.

%% generated 仅供无数据库的确定性测试；production 默认 persistent，失败时保持 not_ready 并重试。
-spec bootstrap_mode() -> persistent | generated.
bootstrap_mode() ->
    case application:get_env(slg_world, bootstrap_mode, persistent) of
        persistent -> persistent;
        generated -> generated;
        Value -> error({invalid_world_config, bootstrap_mode, Value})
    end.

-spec bootstrap_retry_ms() -> pos_integer().
bootstrap_retry_ms() ->
    case application:get_env(slg_world, bootstrap_retry_ms, 1000) of
        Value when is_integer(Value), Value >= 100, Value =< 60000 -> Value;
        Value -> error({invalid_world_config, bootstrap_retry_ms, Value})
    end.
