-module(slg_scheduler_api).

%% @doc 调度领域公开 facade；未来只暴露持久任务提交/查询，不泄露内部 timer 或 worker PID。

-export([health/0, schedule_task/1, enqueue_task/2, claim_task/3, complete_task/3,
    retry_task/3, rebuild_task_index/0, run_task_once/0, run_outbox_once/0,
    run_ws_delivery_once/0, ack_ws_deliveries/2,
    subscribe_tasks/1, unsubscribe_tasks/1, subscribe_tasks/2, unsubscribe_tasks/2,
    subscribe_events/1, unsubscribe_events/1,
    ack_outbox_event/2]).

-spec health() -> map().
health() ->
    (slg_core_api:health())#{application => slg_scheduler,
        task_worker => slg_scheduler_task_worker:health(),
        outbox_worker => slg_scheduler_outbox_worker:health(),
        delivery_worker => slg_scheduler_ws_delivery_worker:health(),
        delivery_bus => slg_core_delivery_bus:health(),
        delivery_store => slg_store_api:ws_delivery_health()}.

%% @doc 独立调度任务的便捷入口。领域事务需要和其他权威变更原子提交时，
%% 使用 enqueue_task/2 把同一个 tx 传入；Redis 索引失败只记录告警，不能回滚 MySQL。
-spec schedule_task(map()) -> {ok, binary()} | {error, term()}.
schedule_task(Task) when is_map(Task) ->
    case slg_store_api:transaction(fun(Tx) -> slg_store_api:enqueue_task(Tx, Task) end) of
        {ok, TaskId} ->
            _ = index_task(Task),
            {ok, TaskId};
        {error, Reason} -> {error, Reason}
    end;
schedule_task(_Task) -> {error, #{class => validation, code => invalid_task, retryable => false}}.

%% 事务内入口不能在 commit 前写 Redis；调度器每轮的 MySQL 扫描会发现并补偿索引。
-spec enqueue_task(slg_store_api:tx(), map()) -> {ok, binary()} | {error, term()}.
enqueue_task(Tx, Task) -> slg_store_api:enqueue_task(Tx, Task).

-spec claim_task(binary(), binary(), pos_integer()) -> {ok, map()} | {error, map()}.
claim_task(TaskId, OwnerId, LeaseSeconds) -> slg_store_api:claim_task(TaskId, OwnerId, LeaseSeconds).

-spec complete_task(binary(), binary(), map()) -> {ok, completed | already_completed} |
    {error, map()}.
complete_task(TaskId, OwnerId, Result) -> slg_store_api:complete_task(TaskId, OwnerId, Result).

-spec retry_task(binary(), binary(), term()) -> {ok, pending | failed} | {error, map()}.
retry_task(TaskId, OwnerId, Reason) -> slg_store_api:retry_task(TaskId, OwnerId, Reason).

-spec rebuild_task_index() -> {ok, non_neg_integer()} | {error, term()}.
rebuild_task_index() -> slg_store_api:rebuild_task_index().

-spec run_task_once() -> {ok, map()} | {error, term()}.
run_task_once() -> slg_scheduler_task_worker:run_once().

-spec run_outbox_once() -> {ok, map()} | {error, term()}.
run_outbox_once() -> slg_scheduler_outbox_worker:run_once().

-spec run_ws_delivery_once() -> {ok, map()} | {error, term()}.
run_ws_delivery_once() -> slg_scheduler_ws_delivery_worker:run_once().

%% @doc Gateway 只能把已认证 player 与稳定 delivery ID 传入；store 执行 player fence，
%% 不接受连接 PID、session 名称或客户端声明的 player。
-spec ack_ws_deliveries(pos_integer(), [pos_integer()]) -> {ok, map()} | {error, map()}.
ack_ws_deliveries(PlayerId, DeliveryIds) ->
    slg_store_api:ack_ws_deliveries(PlayerId, DeliveryIds).

-spec subscribe_tasks(pid()) -> ok | {error, term()}.
subscribe_tasks(Pid) -> slg_scheduler_bus:subscribe_tasks(Pid).

-spec subscribe_tasks(binary(), pid()) -> ok | {error, term()}.
subscribe_tasks(TaskType, Pid) -> slg_scheduler_bus:subscribe_tasks(TaskType, Pid).

-spec unsubscribe_tasks(pid()) -> ok | {error, term()}.
unsubscribe_tasks(Pid) -> slg_scheduler_bus:unsubscribe_tasks(Pid).

-spec unsubscribe_tasks(binary(), pid()) -> ok | {error, term()}.
unsubscribe_tasks(TaskType, Pid) -> slg_scheduler_bus:unsubscribe_tasks(TaskType, Pid).

-spec subscribe_events(pid()) -> ok | {error, term()}.
subscribe_events(Pid) -> slg_scheduler_bus:subscribe_events(Pid).

-spec unsubscribe_events(pid()) -> ok | {error, term()}.
unsubscribe_events(Pid) -> slg_scheduler_bus:unsubscribe_events(Pid).

%% @doc durable event handler 在自身 MySQL 事务提交后调用此函数确认。
%% Event 中的 outbox_owner_id 是当前 relay lease 的 fencing token；未确认、崩溃或
%% 迟到确认都会保留/重放 event_id，调用方必须以 event_id 实现幂等副作用。
-spec ack_outbox_event(binary(), binary()) -> ok | {error, map()}.
ack_outbox_event(EventId, OwnerId) -> slg_store_api:mark_outbox_published(EventId, OwnerId).

-spec index_task(map()) -> ok | {error, term()}.
index_task(#{task_id := TaskId, deadline := Deadline}) ->
    case slg_store_api:task_index_add(TaskId, Deadline) of
        ok -> ok;
        {error, Reason} ->
            logger:warning(#{event => scheduler_task_index_unavailable,
                task_id => TaskId, reason => Reason}),
            {error, Reason}
    end;
index_task(_Task) -> ok.
