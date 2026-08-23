-module(slg_gateway_scheduler_client).

%% @doc Gateway 到 scheduler ACK facade 的分布式适配器。
%% 候选只来自 slg_core 临时服务发现；所有 erpc 尝试共享一个 monotonic 总 deadline，
%% Gateway 因此不需要也不得声明对 slg_scheduler 的静态 application 依赖。

-export([ack_ws_deliveries/2, scheduler_nodes/0]).

-ifdef(TEST).
-export([try_ack_nodes_for_test/5]).
-endif.

-spec ack_ws_deliveries(pos_integer(), [pos_integer()]) -> {ok, map()} | {error, map()}.
ack_ws_deliveries(PlayerId, DeliveryIds) ->
    Nodes = ordered_nodes({PlayerId, DeliveryIds}, scheduler_nodes()),
    Deadline = erlang:monotonic_time(millisecond) +
        slg_gateway_config:delivery_ack_timeout_ms(),
    try_ack_nodes(Nodes, PlayerId, DeliveryIds, Deadline, fun remote_ack/4).

-spec scheduler_nodes() -> [node()].
scheduler_nodes() -> slg_core_api:service_nodes(scheduler).

-spec try_ack_nodes([node()], pos_integer(), [pos_integer()], integer(),
    fun((node(), pos_integer(), [pos_integer()], pos_integer()) -> term())) ->
    {ok, map()} | {error, map()}.
try_ack_nodes([], _PlayerId, _DeliveryIds, _Deadline, _Call) -> unavailable();
try_ack_nodes([Node | Rest], PlayerId, DeliveryIds, Deadline, Call) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining > 0 of
        false -> unavailable();
        true ->
            try Call(Node, PlayerId, DeliveryIds, Remaining) of
                {ok, Result = #{acked := _, already_acked := _}} -> {ok, Result};
                {error, #{retryable := true}} when Rest =/= [] ->
                    try_ack_nodes(Rest, PlayerId, DeliveryIds, Deadline, Call);
                {error, Error = #{class := _, code := _, retryable := _}} -> {error, Error};
                _ when Rest =/= [] ->
                    try_ack_nodes(Rest, PlayerId, DeliveryIds, Deadline, Call);
                _ -> unavailable()
            catch
                _:_ when Rest =/= [] ->
                    try_ack_nodes(Rest, PlayerId, DeliveryIds, Deadline, Call);
                _:_ -> unavailable()
            end
    end.

-spec remote_ack(node(), pos_integer(), [pos_integer()], pos_integer()) -> term().
remote_ack(Node, PlayerId, DeliveryIds, Timeout) ->
    erpc:call(Node, slg_scheduler_api, ack_ws_deliveries, [PlayerId, DeliveryIds], Timeout).

-spec ordered_nodes(term(), [node()]) -> [node()].
ordered_nodes(Key, Nodes) ->
    [Node || {_Score, Node} <- lists:reverse(lists:sort(
        [{erlang:phash2({Key, Node}, 16#100000000), Node}
            || Node <- lists:usort(Nodes)]))].

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => retryable, code => scheduler_service_unavailable,
    retryable => true}}.

-ifdef(TEST).
try_ack_nodes_for_test(Nodes, PlayerId, DeliveryIds, BudgetMs, Call) ->
    try_ack_nodes(Nodes, PlayerId, DeliveryIds,
        erlang:monotonic_time(millisecond) + BudgetMs, Call).
-endif.
