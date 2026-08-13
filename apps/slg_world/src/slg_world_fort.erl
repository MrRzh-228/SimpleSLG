-module(slg_world_fort).

%% @doc fort 的纯规则边界：配置解释、初始领地资格、惰性结算与消费均不依赖进程状态。
-export([plan/1, validate_target/4, settle_and_consume/3, task_id/0, event_id/0]).

-spec plan(term()) -> {ok, map()} | {error, atom()}.
plan(<<"fort">>) ->
    try slg_world_config:fort_rule() of
        #{<<"duration_seconds">> := Duration, <<"cost">> := Cost}
                when is_integer(Duration), Duration > 0, is_map(Cost) ->
            {ok, #{duration_seconds => Duration, cost => Cost}}
    catch
        _:_ -> {error, invalid_fort_config}
    end;
plan(_) -> {error, unsupported_world_building_type}.

-spec validate_target(integer(), integer(), integer(), integer()) -> ok | {error, atom()}.
validate_target(X, Y, CityX, CityY) when is_integer(X), is_integer(Y),
        is_integer(CityX), is_integer(CityY) ->
    Radius = maps:get(territory_radius, slg_world_config:world()),
    case abs(X - CityX) =< Radius andalso abs(Y - CityY) =< Radius of
        false -> {error, tile_not_owned};
        true when X =:= CityX, Y =:= CityY -> {error, tile_occupied_by_city};
        true -> ok
    end;
validate_target(_X, _Y, _CityX, _CityY) -> {error, invalid_coordinate}.

-spec settle_and_consume([map()], map(), non_neg_integer()) ->
    {ok, [map()]} | {error, atom()}.
settle_and_consume(Resources, Costs, Now) when is_list(Resources), is_map(Costs),
        is_integer(Now), Now >= 0 ->
    case lists:all(fun valid_cost/1, maps:to_list(Costs)) of
        false -> {error, invalid_fort_config};
        true ->
            case settle_all(Resources, Now, []) of
                {error, _} = Error -> Error;
                {ok, Settled} -> consume(Settled, Costs)
            end
    end;
settle_and_consume(_Resources, _Costs, _Now) -> {error, invalid_resources}.

-spec settle_all([map()], non_neg_integer(), [map()]) ->
    {ok, [map()]} | {error, invalid_resources}.
settle_all([], _Now, Acc) -> {ok, lists:reverse(Acc)};
settle_all([Resource = #{amount := Amount, capacity := Capacity,
        rate_per_second := Rate, settled_at := SettledAt} | Rest], Now, Acc)
        when is_integer(Amount), Amount >= 0, is_integer(Capacity), Capacity >= Amount,
        is_integer(Rate), Rate >= 0, is_integer(SettledAt), SettledAt >= 0 ->
    Elapsed = max(0, Now - SettledAt),
    %% wall clock 回拨时保留旧结算水位，避免随后把同一段产出重复结算。
    SettlementAt = max(Now, SettledAt),
    Settled = Resource#{amount := min(Capacity, Amount + Rate * Elapsed),
        settled_at := SettlementAt},
    settle_all(Rest, Now, [Settled | Acc]);
settle_all(_Resources, _Now, _Acc) -> {error, invalid_resources}.

-spec consume([map()], map()) -> {ok, [map()]} | {error, atom()}.
consume(Resources, Costs) ->
    Available = maps:from_list([{maps:get(resource_type, Resource),
        maps:get(amount, Resource)} || Resource <- Resources]),
    case lists:all(fun({Type, Cost}) -> maps:is_key(Type, Available)
            andalso maps:get(Type, Available) >= Cost end, maps:to_list(Costs)) of
        true -> {ok, [Resource#{amount := maps:get(amount, Resource) -
            maps:get(maps:get(resource_type, Resource), Costs, 0)} || Resource <- Resources]};
        false ->
            case lists:all(fun(Type) -> maps:is_key(Type, Available) end, maps:keys(Costs)) of
                true -> {error, insufficient_resources};
                false -> {error, invalid_fort_config}
            end
    end.

-spec valid_cost({term(), term()}) -> boolean().
valid_cost({Type, Cost}) -> is_binary(Type) andalso byte_size(Type) > 0
    andalso is_integer(Cost) andalso Cost >= 0.

-spec task_id() -> binary().
task_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).

-spec event_id() -> binary().
event_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).
