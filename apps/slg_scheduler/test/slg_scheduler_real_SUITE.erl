-module(slg_scheduler_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([task_claim_complete_and_recovery/1, redis_index_rebuild/1,
    mysql_scan_recovers_missing_redis_member/1, outbox_requires_durable_ack/1,
    targeted_outbox_and_delivery_lifecycle/1]).

-spec all() -> [atom()].
all() -> [task_claim_complete_and_recovery, redis_index_rebuild,
    mysql_scan_recovers_missing_redis_member, outbox_requires_durable_ack,
    targeted_outbox_and_delivery_lifecycle].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case os:getenv("SLG_REAL_DB_TESTS") of
        "true" ->
            ok = application:set_env(slg_scheduler, poll_interval_ms, 60000),
            {ok, _} = application:ensure_all_started(slg_scheduler),
            ok = wait_until(fun storage_ready/0, 10000),
            {ok, _} = slg_store_api:migrate(),
            Config;
        _ -> {skip, "set SLG_REAL_DB_TESTS=true to run scheduler integration tests"}
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    _ = application:stop(slg_scheduler),
    ok.

-spec task_claim_complete_and_recovery(list()) -> ok.
task_claim_complete_and_recovery(_Config) ->
    TaskId = unique_id("task-lifecycle"),
    OwnerA = unique_id("scheduler-a"),
    OwnerB = unique_id("scheduler-b"),
    Task = task(TaskId, slg_core_api:utc_seconds() - 1),
    {ok, TaskId} = slg_scheduler_api:schedule_task(Task),
    {ok, pending} = task_status(TaskId),
    {ok, Claimed} = slg_scheduler_api:claim_task(TaskId, OwnerA, 30),
    OwnerA = maps:get(claim_owner, Claimed),
    1 = maps:get(attempts, Claimed),
    {error, #{class := not_owner, retryable := true}} =
        slg_scheduler_api:complete_task(TaskId, OwnerB, #{}),
    ok = slg_store_api:query(<<"UPDATE tasks SET claim_until = DATE_SUB(UTC_TIMESTAMP(6), "
        "INTERVAL 1 SECOND) WHERE task_id = ?">>, [TaskId]),
    {ok, [TaskId]} = slg_store_api:recover_tasks(10),
    {ok, Reclaimed} = slg_scheduler_api:claim_task(TaskId, OwnerB, 30),
    2 = maps:get(attempts, Reclaimed),
    {error, #{class := not_owner, retryable := true}} =
        slg_scheduler_api:complete_task(TaskId, OwnerA, #{}),
    {ok, completed} = slg_scheduler_api:complete_task(TaskId, OwnerB, #{done => true}),
    {ok, succeeded} = task_status(TaskId),
    ok = slg_store_api:query(<<"DELETE FROM tasks WHERE task_id = ?">>, [TaskId]),
    ok.

-spec redis_index_rebuild(list()) -> ok.
redis_index_rebuild(_Config) ->
    TaskId = unique_id("task-index"),
    Task = task(TaskId, slg_core_api:utc_seconds() + 3600),
    {ok, TaskId} = slg_scheduler_api:schedule_task(Task),
    {ok, _} = slg_store_api:redis([<<"DEL">>, <<"slg:tasks:deadline:v1">>]),
    {ok, Count} = slg_scheduler_api:rebuild_task_index(),
    true = Count >= 1,
    {ok, [TaskId]} = slg_store_api:redis([
        <<"ZRANGE">>, <<"slg:tasks:deadline:v1">>, <<"0">>, <<"-1">>]),
    ok = slg_store_api:query(<<"DELETE FROM tasks WHERE task_id = ?">>, [TaskId]),
    ok = slg_store_api:task_index_remove(TaskId),
    ok.

%% 事务内 enqueue 不会抢跑写 Redis；即使 ZSet 还有别的成员，MySQL 扫描仍必须发现它。
-spec mysql_scan_recovers_missing_redis_member(list()) -> ok.
mysql_scan_recovers_missing_redis_member(_Config) ->
    IndexedTaskId = unique_id("task-indexed"),
    MissingTaskId = unique_id("task-mysql-only"),
    Deadline = slg_core_api:utc_seconds() - 1,
    {ok, IndexedTaskId} = slg_scheduler_api:schedule_task(task(IndexedTaskId, Deadline)),
    {ok, ok} = slg_store_api:transaction(fun(Tx) ->
        {ok, MissingTaskId} = slg_scheduler_api:enqueue_task(Tx, task(MissingTaskId, Deadline)),
        {ok, ok}
    end),
    Parent = self(),
    Handler = spawn(fun() -> task_handler_loop(Parent) end),
    TaskType = <<"test.task">>,
    ok = slg_scheduler_api:subscribe_tasks(TaskType, Handler),
    try
        {ok, #{candidates := Candidates}} = slg_scheduler_api:run_task_once(),
        true = Candidates >= 2,
        {ok, FirstTask} = receive_task(5000),
        {ok, SecondTask} = receive_task(5000),
        ReceivedIds = lists:sort([maps:get(task_id, FirstTask), maps:get(task_id, SecondTask)]),
        [IndexedTaskId, MissingTaskId] = ReceivedIds,
        %% 两条任务均已从 MySQL 成功 claim；claim 后删除 ZSet 成员是正常的投递语义。
        {ok, running} = task_status(IndexedTaskId),
        {ok, running} = task_status(MissingTaskId)
    after
        ok = slg_scheduler_api:unsubscribe_tasks(TaskType, Handler),
        exit(Handler, shutdown),
        cleanup_task(IndexedTaskId),
        cleanup_task(MissingTaskId)
    end,
    ok.

%% pg 发送只是一跳临时可见性：收到事件后尚未 ACK 时 published_at 必须保持 NULL。
%% 强制 lease 过期后，第二次 relay 仍能收到同一 event_id，最后由显式 ACK 完成。
-spec outbox_requires_durable_ack(list()) -> ok.
outbox_requires_durable_ack(_Config) ->
    EventId = unique_id("event-retry"),
    Event = event(EventId),
    {ok, ok} = slg_store_api:transaction(fun(Tx) ->
        case slg_store_api:enqueue_outbox(Tx, Event) of
            ok -> {ok, ok};
            {error, Reason} -> {error, Reason}
        end
    end),
    Parent = self(),
    {RelayPid, RelayMonitor} = spawn_monitor(fun() ->
        ok = slg_scheduler_api:subscribe_events(self()),
        Parent ! outbox_relay_subscribed,
        receive
            {slg_event, #{event_id := EventId} = DeliveredEvent} ->
                Parent ! {outbox_relay_crashed_after_delivery, DeliveredEvent}
        end
    end),
    try
        ok = await_relay_subscription(),
        {ok, #{delivered := 1}} = slg_scheduler_api:run_outbox_once(),
        {ok, DeliveredEvent} = receive_crashed_delivery(EventId, RelayPid, RelayMonitor, 5000),
        EventId = maps:get(event_id, DeliveredEvent),
        null = maps:get(recipient_player_id, DeliveredEvent),
        {ok, _Columns, [[0]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM outbox_events WHERE event_id = ? AND published_at IS NOT NULL">>,
            [EventId]),
        %% 模拟 handler 在 ACK 前崩溃：event 保持权威 pending，lease 到期后可被重放。
        ok = slg_store_api:query(<<"UPDATE outbox_events SET claim_until = "
            "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE event_id = ?">>, [EventId]),
        ok = slg_scheduler_api:subscribe_events(self()),
        {ok, #{delivered := 1}} = slg_scheduler_api:run_outbox_once(),
        {ok, RedeliveredEvent} = receive_event(EventId, 5000),
        OwnerId2 = maps:get(outbox_owner_id, RedeliveredEvent),
        ok = slg_scheduler_api:ack_outbox_event(EventId, OwnerId2),
        {ok, _PublishedColumns, [[1]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM outbox_events WHERE event_id = ? AND published_at IS NOT NULL">>,
            [EventId])
    after
        ok = slg_scheduler_api:unsubscribe_events(self()),
        ok = slg_store_api:query(<<"DELETE FROM outbox_events WHERE event_id = ?">>, [EventId])
    end,
    ok.

%% 该 case 只使用 fake admission handler 验证 scheduler/store 边界；二进制 WS 证据属于 A3。
-spec targeted_outbox_and_delivery_lifecycle(list()) -> ok | {skip, string()}.
targeted_outbox_and_delivery_lifecycle(_Config) ->
    case stage13_schema_selected() of
        false -> {skip, "set matching non-default SLG_STAGE13_SCHEMA for Stage 13 delivery CT"};
        true -> targeted_outbox_and_delivery_lifecycle()
    end.

targeted_outbox_and_delivery_lifecycle() ->
    Fixture = delivery_fixture(),
    ok = insert_delivery_player(Fixture),
    EventId = maps:get(event_id, Fixture), PlayerId = maps:get(player_id, Fixture),
    Parent = self(), Handler = spawn(fun() -> delivery_handler(Parent) end),
    try
        ok = enqueue_targeted_event(Fixture),
        {ok, #{projected := 1}} = slg_scheduler_api:run_outbox_once(),
        {ok, _, [[1, 1]]} = slg_store_api:query(
            <<"SELECT o.published_at IS NOT NULL, COUNT(d.delivery_id) "
                "FROM outbox_events o LEFT JOIN websocket_deliveries d "
                "ON d.event_id = o.event_id WHERE o.event_id = ? GROUP BY o.id">>, [EventId]),
        ok = slg_scheduler_bus:subscribe_deliveries(Handler),
        {ok, #{accepted := 1}} = slg_scheduler_api:run_ws_delivery_once(),
        DeliveryId = receive
            {delivery_admitted, #{delivery_id := Id, player_id := PlayerId}} -> Id
        after 5000 -> ct:fail(delivery_not_admitted)
        end,
        {ok, _, [[0]]} = slg_store_api:query(
            <<"SELECT acked_at IS NOT NULL FROM websocket_deliveries WHERE delivery_id = ?">>,
            [DeliveryId]),
        {ok, #{acked := 1}} = slg_scheduler_api:ack_ws_deliveries(PlayerId, [DeliveryId]),
        {ok, _, [[1]]} = slg_store_api:query(
            <<"SELECT acked_at IS NOT NULL FROM websocket_deliveries WHERE delivery_id = ?">>,
            [DeliveryId])
    after
        _ = slg_scheduler_bus:unsubscribe_deliveries(Handler),
        exit(Handler, kill),
        ok = cleanup_delivery_fixture(Fixture)
    end,
    ok.

stage13_schema_selected() ->
    case {os:getenv("SLG_STAGE13_SCHEMA"), os:getenv("SLG_MYSQL_DATABASE")} of
        {Schema, Schema} when Schema =/= false, Schema =/= "", Schema =/= "slg" -> true;
        _ -> false
    end.

delivery_fixture() ->
    Base = erlang:unique_integer([positive]),
    #{world_id => 830000000 + Base, account_id => 840000000 + Base,
        player_id => 850000000 + Base, event_id => unique_id("scheduler-delivery")}.

insert_delivery_player(#{world_id := WorldId, account_id := AccountId,
        player_id := PlayerId}) ->
    Suffix = integer_to_binary(PlayerId),
    ok = slg_store_api:query(
        <<"INSERT INTO worlds (id, world_name, width, height) VALUES (?, ?, 64, 64)">>,
        [WorldId, <<"s13-scheduler-", Suffix/binary>>]),
    ok = slg_store_api:query(
        <<"INSERT INTO accounts (id, account_name, password_hash) VALUES (?, ?, ?)">>,
        [AccountId, <<"s13-sa-", Suffix/binary>>,
            <<"000000000000000000000000000000000000000000000000000000000000">>]),
    slg_store_api:query(
        <<"INSERT INTO players (id, account_id, world_id, player_name, "
            "player_name_normalized) VALUES (?, ?, ?, ?, ?)">>,
        [PlayerId, AccountId, WorldId, <<"s13-sp-", Suffix/binary>>,
            <<"s13-sp-", Suffix/binary>>]).

enqueue_targeted_event(#{event_id := EventId, player_id := PlayerId}) ->
    Event = #{event_id => EventId, aggregate_type => <<"task">>, aggregate_id => PlayerId,
        recipient_player_id => PlayerId, event_type => <<"task.changed.v1">>,
        correlation_id => unique_id("scheduler-correlation"),
        payload => #{task_id => EventId, status => <<"pending">>}, payload_version => 1},
    {ok, ok} = slg_store_api:transaction(fun(Tx) ->
        case slg_store_api:enqueue_outbox(Tx, Event) of
            ok -> {ok, ok};
            {error, Reason} -> {error, Reason}
        end
    end),
    ok.

delivery_handler(Parent) ->
    receive
        {'$gen_call', From, {slg_ws_delivery, Delivery}} ->
            Parent ! {delivery_admitted, Delivery},
            gen_server:reply(From, accepted),
            delivery_handler(Parent)
    end.

cleanup_delivery_fixture(#{event_id := EventId, player_id := PlayerId,
        account_id := AccountId, world_id := WorldId}) ->
    _ = slg_store_api:query(
        <<"DELETE FROM websocket_deliveries WHERE event_id = ?">>, [EventId]),
    _ = slg_store_api:query(<<"DELETE FROM outbox_events WHERE event_id = ?">>, [EventId]),
    _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]),
    _ = slg_store_api:query(<<"DELETE FROM worlds WHERE id = ?">>, [WorldId]),
    ok.

-spec receive_crashed_delivery(binary(), pid(), reference(), non_neg_integer()) ->
    {ok, map()} | {error, timeout}.
receive_crashed_delivery(EventId, RelayPid, RelayMonitor, Remaining) when Remaining =< 0 ->
    _ = {EventId, RelayPid, RelayMonitor},
    {error, timeout};
receive_crashed_delivery(EventId, RelayPid, RelayMonitor, Remaining) ->
    receive
        {outbox_relay_crashed_after_delivery, #{event_id := EventId} = Event} ->
            receive
                {'DOWN', RelayMonitor, process, RelayPid, normal} -> {ok, Event}
            after Remaining -> {error, timeout}
            end;
        _Other -> receive_crashed_delivery(EventId, RelayPid, RelayMonitor, Remaining)
    after Remaining -> {error, timeout}
    end.

-spec await_relay_subscription() -> ok.
await_relay_subscription() ->
    receive outbox_relay_subscribed -> ok after 5000 -> ct:fail(outbox_relay_not_subscribed) end.

-spec receive_task(non_neg_integer()) -> {ok, map()} | {error, timeout}.
receive_task(Remaining) when Remaining =< 0 -> {error, timeout};
receive_task(Remaining) ->
    Started = erlang:monotonic_time(millisecond),
    receive
        {slg_task, Task} -> {ok, Task};
        _Other -> receive_task(Remaining - elapsed(Started))
    after Remaining -> {error, timeout}
    end.

-spec task_handler_loop(pid()) -> no_return().
task_handler_loop(Parent) ->
    receive
        {'$gen_call', From, {slg_task_delivery, Task}} ->
            gen_server:reply(From, accepted),
            Parent ! {slg_task, Task},
            task_handler_loop(Parent)
    end.

-spec receive_event(binary(), non_neg_integer()) -> {ok, map()} | {error, timeout}.
receive_event(_EventId, Remaining) when Remaining =< 0 -> {error, timeout};
receive_event(EventId, Remaining) ->
    Started = erlang:monotonic_time(millisecond),
    receive
        {slg_event, #{event_id := EventId} = Event} -> {ok, Event};
        {slg_event, _Other} ->
            receive_event(EventId, Remaining - elapsed(Started));
        _Other ->
            receive_event(EventId, Remaining - elapsed(Started))
    after Remaining -> {error, timeout}
    end.

-spec elapsed(integer()) -> non_neg_integer().
elapsed(Started) -> max(1, erlang:monotonic_time(millisecond) - Started).

-spec task(binary(), integer()) -> map().
task(TaskId, Deadline) -> #{task_id => TaskId, task_type => <<"test.task">>,
    aggregate_type => <<"test">>, aggregate_id => 1, command_id => unique_id("command"),
    deadline => Deadline, payload => #{task_id => TaskId}, payload_version => 1,
    max_attempts => 3}.

-spec event(binary()) -> map().
event(EventId) -> #{event_id => EventId, aggregate_type => <<"test">>, aggregate_id => 1,
    event_type => <<"test.event">>, correlation_id => unique_id("correlation"),
    payload => #{event_id => EventId}, payload_version => 1}.

-spec task_status(binary()) -> {ok, atom()} | {error, term()}.
task_status(TaskId) ->
    case slg_store_api:task_state(TaskId) of
        {ok, #{status := Status}} -> {ok, Status};
        Other -> Other
    end.

-spec cleanup_task(binary()) -> ok.
cleanup_task(TaskId) ->
    ok = slg_store_api:query(<<"DELETE FROM tasks WHERE task_id = ?">>, [TaskId]),
    _ = slg_store_api:task_index_remove(TaskId),
    ok.

-spec unique_id(string()) -> binary().
unique_id(Prefix) -> iolist_to_binary([Prefix, $-, integer_to_list(
    erlang:unique_integer([positive]))]).

-spec storage_ready() -> boolean().
storage_ready() ->
    Health = slg_store_pool:health(),
    maps:get(mysql_connections, Health, 0) =:= slg_store_config:mysql_pool_size() andalso
        maps:get(redis_connections, Health, 0) =:= slg_store_config:redis_pool_size().

-spec wait_until(fun(() -> boolean()), non_neg_integer()) -> ok | {error, timeout}.
wait_until(_Predicate, Remaining) when Remaining =< 0 -> {error, timeout};
wait_until(Predicate, Remaining) ->
    case Predicate() of
        true -> ok;
        false -> receive after 100 -> wait_until(Predicate, Remaining - 100) end
    end.
