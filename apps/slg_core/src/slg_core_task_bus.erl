-module(slg_core_task_bus).

%% @doc 持久 task 的瞬态跨节点投递契约。pg 只发现同 task_type 的候选 handler；
%% scheduler 必须取得 admission ACK 才能认为已投递，领域效果与 claim 终态仍由 MySQL 裁决。
-export([subscribe/2, unsubscribe/2, dispatch/2, members/1, health/0]).

-define(GROUP_PREFIX, {slg_core, task_handlers, v1}).
-define(DELIVERY_WINDOW_SIZE, 32).
%% Stage 11 task 均持久化 max_attempts=10；十个轮转窗口可完整覆盖 320 个领域节点。
%% 超出计划支持拓扑必须显式失败，不能静默截断掉合法 owner。
-define(MAX_SUPPORTED_MEMBERS, 320).

-type delivery_error() :: no_subscribers | not_accepted | timeout | unavailable | term().
-export_type([delivery_error/0]).

-spec subscribe(binary(), pid()) -> ok | {error, term()}.
subscribe(TaskType, Pid) when is_binary(TaskType), byte_size(TaskType) > 0, is_pid(Pid) ->
    case length(members(TaskType)) < ?MAX_SUPPORTED_MEMBERS of
        true ->
            try pg:join(slg_core_pg, group(TaskType), Pid) of
                ok -> ok
            catch exit:_ -> {error, pg_unavailable}
            end;
        false -> {error, handler_capacity_exceeded}
    end;
subscribe(_TaskType, _Pid) -> {error, invalid_subscriber}.

-spec unsubscribe(binary(), pid()) -> ok | {error, term()}.
unsubscribe(TaskType, Pid) when is_binary(TaskType), byte_size(TaskType) > 0, is_pid(Pid) ->
    try pg:leave(slg_core_pg, group(TaskType), Pid) of
        ok -> ok;
        not_joined -> ok
    catch exit:_ -> {error, pg_unavailable}
    end;
unsubscribe(_TaskType, _Pid) -> {error, invalid_subscriber}.

%% @doc 依次请求候选 handler 做有界 admission。非 owner handler 返回 not_owner 后继续
%% 探测；所有候选均拒绝时由 scheduler 使用原 claim 执行 fenced retry。
-spec dispatch(map(), pos_integer()) -> {ok, pid()} | {error, delivery_error()}.
dispatch(Task = #{task_type := TaskType}, TimeoutMs)
        when is_binary(TaskType), is_integer(TimeoutMs), TimeoutMs > 0 ->
    case delivery_window(Task, members(TaskType)) of
        {ok, []} -> {error, no_subscribers};
        {ok, Candidates} ->
            Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
            PerCandidate = max(1, TimeoutMs div length(Candidates)),
            dispatch_members(Candidates, Task, Deadline, PerCandidate, no_subscribers);
        {error, Reason} -> {error, Reason}
    end;
dispatch(_Task, _TimeoutMs) -> {error, invalid_task}.

%% @doc is_process_alive/1 只接受本地 PID；远端 PID 的存活由 pg 成员变更和有界 call
%% 共同探测，不能因本地 BIF badarg 把整个跨节点成员集合误判为空。
-spec members(binary()) -> [pid()].
members(TaskType) when is_binary(TaskType) ->
    try pg:get_members(slg_core_pg, group(TaskType)) of
        Pids when is_list(Pids) ->
            lists:sort(fun pid_before/2, [Pid || Pid <- Pids, member_candidate(Pid)])
    catch _:_ -> []
    end.

%% @doc 明确暴露计划支持的 handler 上限；并发订阅竞态即使越界，health 与 dispatch
%% 也会 fail closed，而不是继续使用一个静默丢 owner 的固定前缀。
-spec health() -> map().
health() ->
    Groups = try pg:which_groups(slg_core_pg) catch _:_ -> [] end,
    Counts = [{TaskType, length(members(TaskType))}
        || {?GROUP_PREFIX, TaskType} <- Groups, is_binary(TaskType)],
    OverCapacity = [#{task_type => TaskType, members => Count}
        || {TaskType, Count} <- Counts, Count > ?MAX_SUPPORTED_MEMBERS],
    #{max_supported_members => ?MAX_SUPPORTED_MEMBERS,
        over_capacity => OverCapacity, healthy => OverCapacity =:= []}.

-spec dispatch_members([pid()], map(), integer(), pos_integer(), delivery_error()) ->
    {ok, pid()} | {error, delivery_error()}.
dispatch_members([], _Task, _Deadline, _PerCandidate, Reason) -> {error, Reason};
dispatch_members([Pid | Rest], Task, Deadline, PerCandidate, _PreviousReason) ->
    case remaining_ms(Deadline) of
        0 -> {error, timeout};
        Remaining ->
            case deliver(Pid, Task, min(Remaining, PerCandidate)) of
                accepted -> {ok, Pid};
                {retry, Reason} ->
                    dispatch_members(Rest, Task, Deadline, PerCandidate, Reason);
                {error, Reason} ->
                    dispatch_members(Rest, Task, Deadline, PerCandidate, Reason);
                _Unexpected ->
                    dispatch_members(Rest, Task, Deadline, PerCandidate, not_accepted)
            end
    end.

-spec deliver(pid(), map(), pos_integer()) -> accepted | {retry, term()} | {error, term()}.
deliver(Pid, Task, TimeoutMs) ->
    try gen_server:call(Pid, {slg_task_delivery, Task}, TimeoutMs) of
        Reply -> Reply
    catch
        exit:{timeout, _} -> {error, timeout};
        exit:_ -> {error, unavailable}
    end.

-spec member_candidate(pid()) -> boolean().
member_candidate(Pid) when node(Pid) =:= node() -> is_process_alive(Pid);
member_candidate(Pid) -> is_pid(Pid).

-spec pid_before(pid(), pid()) -> boolean().
pid_before(Left, Right) -> {node(Left), Left} < {node(Right), Right}.

-spec delivery_window(map(), [pid()]) -> {ok, [pid()]} | {error, handler_capacity_exceeded}.
delivery_window(_Task, Members) when length(Members) > ?MAX_SUPPORTED_MEMBERS ->
    {error, handler_capacity_exceeded};
delivery_window(_Task, []) -> {ok, []};
delivery_window(Task, Members) ->
    Count = length(Members),
    Attempts = max(1, maps:get(attempts, Task, 1)),
    TaskId = maps:get(task_id, Task, <<>>),
    Base = erlang:phash2(TaskId, Count),
    Offset = (Base + (Attempts - 1) * ?DELIVERY_WINDOW_SIZE) rem Count,
    Rotated = lists:nthtail(Offset, Members) ++ lists:sublist(Members, Offset),
    {ok, lists:sublist(Rotated, min(?DELIVERY_WINDOW_SIZE, Count))}.

-spec remaining_ms(integer()) -> non_neg_integer().
remaining_ms(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

-spec group(binary()) -> tuple().
group(TaskType) -> {?GROUP_PREFIX, TaskType}.
