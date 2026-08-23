-module(slg_scheduler_bus).

%% @doc scheduler 的临时投递总线。
%%
%% pg 成员只代表当前可接收进程，绝不承载任务或事件权威状态。task 和 outbox 都选择
%% 一个 handler；outbox handler 须在自身持久副作用提交后显式 ACK，MySQL lease 决定重放。

-export([subscribe_tasks/1, unsubscribe_tasks/1, subscribe_tasks/2, unsubscribe_tasks/2,
    subscribe_events/1, unsubscribe_events/1,
    dispatch_task/1, dispatch_task/2, publish_event/1,
    subscribe_deliveries/1, unsubscribe_deliveries/1, deliver_ws/2]).

-define(TASK_GROUP, {slg_scheduler, tasks, v1}).
-define(EVENT_GROUP, {slg_scheduler, events, v1}).

-spec subscribe_tasks(pid()) -> ok | {error, term()}.
subscribe_tasks(Pid) -> join(?TASK_GROUP, Pid).

-spec subscribe_tasks(binary(), pid()) -> ok | {error, term()}.
subscribe_tasks(TaskType, Pid) when is_binary(TaskType) ->
    slg_core_task_bus:subscribe(TaskType, Pid).

-spec unsubscribe_tasks(pid()) -> ok | {error, term()}.
unsubscribe_tasks(Pid) -> leave(?TASK_GROUP, Pid).

-spec unsubscribe_tasks(binary(), pid()) -> ok | {error, term()}.
unsubscribe_tasks(TaskType, Pid) when is_binary(TaskType) ->
    slg_core_task_bus:unsubscribe(TaskType, Pid).

-spec subscribe_events(pid()) -> ok | {error, term()}.
subscribe_events(Pid) -> join(?EVENT_GROUP, Pid).

-spec unsubscribe_events(pid()) -> ok | {error, term()}.
unsubscribe_events(Pid) -> leave(?EVENT_GROUP, Pid).

-spec dispatch_task(map()) -> {ok, pid()} | {error, no_subscribers | term()}.
dispatch_task(Task) when is_map(Task) ->
    dispatch_task(Task, slg_scheduler_config:task_dispatch_timeout_ms()).

-spec dispatch_task(map(), pos_integer()) -> {ok, pid()} | {error, term()}.
dispatch_task(Task, TotalTimeoutMs) when is_map(Task), is_integer(TotalTimeoutMs),
        TotalTimeoutMs > 0 ->
    slg_core_task_bus:dispatch(Task, TotalTimeoutMs).

-spec publish_event(map()) -> {ok, pid()} | {error, no_subscribers | term()}.
publish_event(Event) when is_map(Event) ->
    case members(?EVENT_GROUP) of
        [] -> {error, no_subscribers};
        Members ->
            EventId = maps:get(event_id, Event, <<>>),
            Index = erlang:phash2(EventId, length(Members)) + 1,
            Pid = lists:nth(Index, Members),
            Pid ! {slg_event, Event},
            {ok, Pid}
    end.

%% Gateway A3 只需依赖 slg_core；这里的 wrapper 让 scheduler job 不依赖 Gateway 模块。
-spec subscribe_deliveries(pid()) -> ok | {error, term()}.
subscribe_deliveries(Pid) -> slg_core_delivery_bus:subscribe(Pid).

-spec unsubscribe_deliveries(pid()) -> ok | {error, term()}.
unsubscribe_deliveries(Pid) -> slg_core_delivery_bus:unsubscribe(Pid).

-spec deliver_ws(map(), pos_integer()) -> {ok, pid()} | {error, term()}.
deliver_ws(Delivery, TotalTimeoutMs) ->
    slg_core_delivery_bus:dispatch(Delivery, TotalTimeoutMs).

-spec join(term(), pid()) -> ok | {error, term()}.
join(_Group, Pid) when not is_pid(Pid) -> {error, invalid_subscriber};
join(Group, Pid) ->
    try pg:join(slg_core_pg, Group, Pid) of
        ok -> ok
    catch
        exit:_ -> {error, pg_unavailable}
    end.

-spec leave(term(), pid()) -> ok | {error, term()}.
leave(_Group, Pid) when not is_pid(Pid) -> {error, invalid_subscriber};
leave(Group, Pid) ->
    try pg:leave(slg_core_pg, Group, Pid) of
        ok -> ok;
        not_joined -> ok
    catch
        exit:_ -> {error, pg_unavailable}
    end.

-spec members(term()) -> [pid()].
members(Group) ->
    try pg:get_members(slg_core_pg, Group) of
        Pids when is_list(Pids) -> [Pid || Pid <- Pids,
            node(Pid) =/= node() orelse is_process_alive(Pid)]
    catch
        _:_ -> []
    end.
