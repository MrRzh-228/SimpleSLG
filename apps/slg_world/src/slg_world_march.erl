-module(slg_world_march).

%% @doc 行军的稳定标识、请求摘要和公开结果转换。随机 ID 会让 commit 结果未知后的重试
%% 产生第二条任务，因此 march/task/event ID 全部由原 command_id 分域派生。
-export([plan/3, plan/4, march_id/1, arrival_task_id/1, source_confirm_task_id/1,
    event_id/2, request_hash/1, validate_troop_start/4]).

-spec plan({non_neg_integer(), non_neg_integer()}, {non_neg_integer(), non_neg_integer()},
    #{term() => pos_integer()}) -> {ok, map()} | {error, atom()}.
plan(Start, Target, Terrain) ->
    Rule = slg_world_config:march_rule(),
    plan(Start, Target, #{terrain => Terrain, truncated => false}, Rule).

-spec plan({non_neg_integer(), non_neg_integer()}, {non_neg_integer(), non_neg_integer()},
    #{terrain := map(), truncated := boolean()} |
        #{terrain := map(), truncated := boolean(), loaded_tiles := non_neg_integer(),
            bounds := map()},
    map()) -> {ok, map()} | {error, atom()}.
plan(Start, Target, #{terrain := Terrain, truncated := Truncated}, Rule) ->
    case slg_world_pathfinding:find(Start, Target, Terrain, Rule) of
        {ok, PathResult = #{total_cost := Cost}} ->
            {ok, PathResult#{duration_seconds => slg_world_pathfinding:duration_seconds(
                Cost, maps:get(speed_units_per_second, Rule)),
                config_version => maps:get(config_version, Rule)}};
        %% 有界窗口未覆盖全图时不能把窗口外的潜在绕路误报为绝对不可达。
        {error, unreachable} when Truncated -> {error, path_too_complex};
        {error, Reason} -> {error, Reason}
    end.

-spec march_id(binary()) -> pos_integer().
march_id(CommandId) -> stable_integer(<<"march:", CommandId/binary>>).

-spec arrival_task_id(binary()) -> binary().
arrival_task_id(CommandId) -> stable_hex(<<"march-arrival:", CommandId/binary>>).

-spec source_confirm_task_id(pos_integer()) -> binary().
source_confirm_task_id(MarchId) -> stable_hex(<<"march-source-confirm:",
    (integer_to_binary(MarchId))/binary>>).

-spec event_id(binary(), binary()) -> binary().
event_id(Phase, StableId) -> stable_hex(<<"march-event:", Phase/binary, $:, StableId/binary>>).

-spec request_hash(map()) -> binary().
request_hash(#{troop_id := TroopId, world_id := WorldId,
        start_x := SX, start_y := SY, target_x := TX, target_y := TY}) ->
    crypto:hash(sha256, <<"world.march.start:", TroopId:64/unsigned-big,
        WorldId:64/unsigned-big, SX:32/unsigned-big, SY:32/unsigned-big,
        TX:32/unsigned-big, TY:32/unsigned-big>>).

%% @doc 客户端起点只承担乐观一致性校验。部队正在行军、残留 active march 与
%% 空闲部队位置过期是三种不同冲突；只有前两种可等待同一部队状态收敛后重试。
-spec validate_troop_start(binary(), boolean(),
    {pos_integer(), non_neg_integer(), non_neg_integer()},
    {pos_integer(), non_neg_integer(), non_neg_integer()}) ->
    ok | {error, troop_busy | troop_not_idle | troop_origin_mismatch}.
validate_troop_start(<<"idle">>, true, _Actual, _Requested) ->
    {error, troop_busy};
validate_troop_start(<<"idle">>, false, Position, Position) ->
    ok;
validate_troop_start(<<"idle">>, false, _Actual, _Requested) ->
    {error, troop_origin_mismatch};
validate_troop_start(_State, _HasActiveMarch, _Actual, _Requested) ->
    {error, troop_not_idle}.

-spec stable_integer(binary()) -> pos_integer().
stable_integer(Value) ->
    <<Id:63/unsigned-big, _/bitstring>> = crypto:hash(sha256, Value),
    Id + 1.

-spec stable_hex(binary()) -> binary().
stable_hex(Value) ->
    <<Prefix:16/binary, _/binary>> = crypto:hash(sha256, Value),
    binary:encode_hex(Prefix, lowercase).
