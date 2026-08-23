-module(slg_core_delivery_bus).

%% @doc WebSocket delivery 的瞬态跨节点 admission 总线。
%%
%% `pg` 只发现当前可接收的 Gateway handler；MySQL delivery 仍是唯一权威 backlog。
%% 每次 dispatch 都使用调用方提供的共享总预算，并限制候选窗口，避免坏节点或慢 handler
%% 把 timeout 按成员数串行放大。accepted 只代表节点内有界队列接收，不代表客户端 ACK。

-export([subscribe/1, unsubscribe/1, dispatch/2, members/0, health/0]).

-define(GROUP, {slg_core, delivery_handlers, v1}).
-define(DELIVERY_WINDOW_SIZE, 32).
-define(MAX_SUPPORTED_MEMBERS, 320).

-type delivery_error() :: no_subscribers | not_accepted | timeout | unavailable |
    handler_capacity_exceeded | invalid_delivery | term().
-export_type([delivery_error/0]).

-spec subscribe(pid()) -> ok | {error, term()}.
subscribe(Pid) when is_pid(Pid) ->
    case length(members()) < ?MAX_SUPPORTED_MEMBERS of
        true ->
            try pg:join(slg_core_pg, ?GROUP, Pid) of
                ok -> ok
            catch exit:_ -> {error, pg_unavailable}
            end;
        false -> {error, handler_capacity_exceeded}
    end;
subscribe(_Pid) -> {error, invalid_subscriber}.

-spec unsubscribe(pid()) -> ok | {error, term()}.
unsubscribe(Pid) when is_pid(Pid) ->
    try pg:leave(slg_core_pg, ?GROUP, Pid) of
        ok -> ok;
        not_joined -> ok
    catch exit:_ -> {error, pg_unavailable}
    end;
unsubscribe(_Pid) -> {error, invalid_subscriber}.

%% @doc attempts 只旋转本次候选窗口，不改变稳定 delivery_id 或持久 claim owner。
-spec dispatch(map(), pos_integer()) -> {ok, pid()} | {error, delivery_error()}.
dispatch(Delivery = #{delivery_id := DeliveryId}, TimeoutMs)
        when is_integer(DeliveryId), DeliveryId > 0,
            is_integer(TimeoutMs), TimeoutMs > 0 ->
    case delivery_window(Delivery, members()) of
        {ok, []} -> {error, no_subscribers};
        {ok, Candidates} ->
            Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
            PerCandidate = max(1, TimeoutMs div length(Candidates)),
            dispatch_members(Candidates, Delivery, Deadline, PerCandidate, no_subscribers);
        {error, Reason} -> {error, Reason}
    end;
dispatch(_Delivery, _TimeoutMs) -> {error, invalid_delivery}.

%% 远端 PID 的存活只能依赖 pg 变更和有界 call；is_process_alive/1 仅用于本地成员。
-spec members() -> [pid()].
members() ->
    try pg:get_members(slg_core_pg, ?GROUP) of
        Pids when is_list(Pids) ->
            lists:sort(fun pid_before/2, [Pid || Pid <- Pids, member_candidate(Pid)])
    catch _:_ -> []
    end.

-spec health() -> map().
health() ->
    Count = length(members()),
    #{members => Count, max_supported_members => ?MAX_SUPPORTED_MEMBERS,
        delivery_window_size => ?DELIVERY_WINDOW_SIZE,
        healthy => Count =< ?MAX_SUPPORTED_MEMBERS}.

-spec dispatch_members([pid()], map(), integer(), pos_integer(), delivery_error()) ->
    {ok, pid()} | {error, delivery_error()}.
dispatch_members([], _Delivery, _Deadline, _PerCandidate, Reason) -> {error, Reason};
dispatch_members([Pid | Rest], Delivery, Deadline, PerCandidate, _PreviousReason) ->
    case remaining_ms(Deadline) of
        0 -> {error, timeout};
        Remaining ->
            case deliver(Pid, Delivery, min(Remaining, PerCandidate)) of
                accepted -> {ok, Pid};
                {retry, Reason} ->
                    dispatch_members(Rest, Delivery, Deadline, PerCandidate, Reason);
                {error, Reason} ->
                    dispatch_members(Rest, Delivery, Deadline, PerCandidate, Reason);
                _Unexpected ->
                    dispatch_members(Rest, Delivery, Deadline, PerCandidate, not_accepted)
            end
    end.

-spec deliver(pid(), map(), pos_integer()) -> term().
deliver(Pid, Delivery, TimeoutMs) ->
    try gen_server:call(Pid, {slg_ws_delivery, Delivery}, TimeoutMs) of
        Reply -> Reply
    catch
        exit:{timeout, _} -> {error, timeout};
        exit:_ -> {error, unavailable}
    end.

-spec delivery_window(map(), [pid()]) ->
    {ok, [pid()]} | {error, handler_capacity_exceeded}.
delivery_window(_Delivery, Members) when length(Members) > ?MAX_SUPPORTED_MEMBERS ->
    {error, handler_capacity_exceeded};
delivery_window(_Delivery, []) -> {ok, []};
delivery_window(Delivery, Members) ->
    Count = length(Members),
    Attempts = max(1, maps:get(attempts, Delivery, 1)),
    DeliveryId = maps:get(delivery_id, Delivery),
    Base = erlang:phash2(DeliveryId, Count),
    Offset = (Base + (Attempts - 1) * ?DELIVERY_WINDOW_SIZE) rem Count,
    Rotated = lists:nthtail(Offset, Members) ++ lists:sublist(Members, Offset),
    {ok, lists:sublist(Rotated, min(?DELIVERY_WINDOW_SIZE, Count))}.

-spec member_candidate(pid()) -> boolean().
member_candidate(Pid) when node(Pid) =:= node() -> is_process_alive(Pid);
member_candidate(Pid) -> is_pid(Pid).

-spec pid_before(pid(), pid()) -> boolean().
pid_before(Left, Right) -> {node(Left), Left} < {node(Right), Right}.

-spec remaining_ms(integer()) -> non_neg_integer().
remaining_ms(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).
