-module(slg_player_resource).

%% @doc 资源惰性结算与消费的纯领域规则；所有数值均为整数，避免浮点累计误差。
-export([settle/2, consume/2]).

-type resource() :: #{resource_type := binary(), amount := non_neg_integer(),
    capacity := non_neg_integer(), rate_per_second := non_neg_integer(),
    version := pos_integer()}.

-spec settle(resource(), integer()) -> {ok, resource()} | {error, invalid_resource}.
settle(Resource = #{resource_type := Type, amount := Amount, capacity := Capacity,
        rate_per_second := Rate, version := Version}, Elapsed0)
        when is_binary(Type), byte_size(Type) > 0, is_integer(Amount), Amount >= 0,
        is_integer(Capacity), Capacity >= Amount, is_integer(Rate), Rate >= 0,
        is_integer(Version), Version > 0, is_integer(Elapsed0) ->
    %% wall clock 回拨不允许扣除已经持久化的资源，负 elapsed 按 0 处理并保留结算基点。
    Elapsed = max(0, Elapsed0),
    {ok, Resource#{amount := min(Capacity, Amount + Rate * Elapsed)}};
settle(_Resource, _Elapsed) -> {error, invalid_resource}.

-spec consume([resource()], map()) ->
    {ok, [resource()]} | {error, invalid_resource_cost | insufficient_resources}.
consume(Resources, Costs) when is_list(Resources), is_map(Costs) ->
    case valid_costs(Costs) of
        false -> {error, invalid_resource_cost};
        true -> consume_validated(Resources, Costs)
    end;
consume(_Resources, _Costs) -> {error, invalid_resource_cost}.

-spec consume_validated([resource()], map()) ->
    {ok, [resource()]} | {error, invalid_resource_cost | insufficient_resources}.
consume_validated(Resources, Costs) ->
    case resource_index(Resources, #{}) of
        {error, invalid_resource} -> {error, invalid_resource_cost};
        {ok, Available} ->
            case lists:all(fun({Type, Cost}) ->
                    maps:is_key(Type, Available) andalso maps:get(Type, Available) >= Cost
                end, maps:to_list(Costs)) of
                false -> classify_unavailable_cost(Costs, Available);
                true -> {ok, [consume_one(Resource, Costs) || Resource <- Resources]}
            end
    end.

%% 畸形或重复资源类型说明调用方没有提供完整聚合，必须在进入扣减逻辑前拒绝。
-spec resource_index([term()], map()) -> {ok, map()} | {error, invalid_resource}.
resource_index([], Acc) -> {ok, Acc};
resource_index([Resource = #{resource_type := Type, amount := Amount} | Rest], Acc) ->
    case slg_player_resource:settle(Resource, 0) of
        {ok, _} ->
            case maps:is_key(Type, Acc) of
                true -> {error, invalid_resource};
                false -> resource_index(Rest, Acc#{Type => Amount})
            end;
        {error, invalid_resource} -> {error, invalid_resource}
    end;
resource_index(_Resources, _Acc) -> {error, invalid_resource}.

-spec classify_unavailable_cost(map(), map()) ->
    {error, invalid_resource_cost | insufficient_resources}.
classify_unavailable_cost(Costs, Available) ->
    case lists:all(fun(Type) -> maps:is_key(Type, Available) end, maps:keys(Costs)) of
        true -> {error, insufficient_resources};
        false -> {error, invalid_resource_cost}
    end.

-spec consume_one(resource(), map()) -> resource().
consume_one(Resource = #{resource_type := Type, amount := Amount}, Costs) ->
    Resource#{amount := Amount - maps:get(Type, Costs, 0)}.

-spec valid_costs(map()) -> boolean().
valid_costs(Costs) ->
    lists:all(fun({Type, Cost}) -> is_binary(Type) andalso byte_size(Type) > 0 andalso
        is_integer(Cost) andalso Cost >= 0 end, maps:to_list(Costs)).
