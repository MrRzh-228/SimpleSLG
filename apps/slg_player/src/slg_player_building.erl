-module(slg_player_building).

%% @doc 城内建筑升级的纯规则。数据库负责串行化队列与资源扣减，本模块只解释版本化配置。
-export([upgrade_plan/1, task_id/0, merge_completion/2]).

-spec upgrade_plan(map()) -> {ok, map()} | {error, atom()}.
upgrade_plan(#{building_type := Type, level := Level})
        when is_binary(Type), is_integer(Level), Level > 0 ->
    MaxLevel = slg_player_config:building_upgrade_max_level(),
    case Level >= MaxLevel of
        true -> {error, building_max_level};
        false ->
            try slg_player_config:building_upgrade_rule(Type) of
                #{<<"duration_seconds">> := Duration, <<"cost">> := Cost,
                        <<"rate_delta">> := RateDelta,
                        <<"capacity_delta">> := CapacityDelta} ->
                    {ok, #{target_level => Level + 1, duration_seconds => Duration,
                        cost => Cost, rate_delta => RateDelta, capacity_delta => CapacityDelta}}
            catch
                error:{badkey, _} -> {error, unsupported_building_type}
            end
    end;
upgrade_plan(_Building) -> {error, invalid_building}.

%% task_id 在命令首次执行前生成并随 processed_commands 持久化；重试命令从该结果恢复，
%% 因而不会依赖进程内随机值或 Redis 状态。
-spec task_id() -> binary().
task_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).

%% @doc 完成通知只能推动缓存版本前进。若玩家已开始下一次升级，旧通知的 version
%% 小于缓存 version，必须丢弃，MySQL 权威状态不会被迟到 cast 在内存中回退。
-spec merge_completion(map(), [map()]) -> [map()].
merge_completion(#{building_id := BuildingId, level := Level, version := Version}, Buildings) ->
    [case maps:get(building_id, Existing) =:= BuildingId andalso
            Version > maps:get(version, Existing) of
        true -> Existing#{level := Level, state := <<"idle">>, version := Version,
            task_id => <<>>, finish_at => 0};
        false -> Existing
    end || Existing <- Buildings];
merge_completion(_Completion, Buildings) -> Buildings.
