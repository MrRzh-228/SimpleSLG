-module(slg_store_api).

%% @doc MySQL/Redis 的稳定公开 facade。
%% 调用在进入驱动 mailbox 前必须先取得有界 lease；连接异常统一转换为可分类错误，
%% 领域进程不应看到驱动 PID、退出信号或内部错误 term。

-export([health/0, mysql_pool_capacity/0, mysql_readiness/1,
    query/2, query/3, transaction/1, redis/1, migrate/0,
    enqueue_outbox/2, enqueue_task/2, claim_task/3, complete_task/3, retry_task/3,
    recover_tasks/1, due_task_ids/1, active_tasks_for_index/2,
    task_index_add/2, task_index_remove/1, task_candidates/2, rebuild_task_index/0,
    task_state/1, claim_outbox/3, mark_outbox_published/2, retry_outbox/3,
    project_ws_delivery/2, claim_ws_deliveries/3, release_ws_delivery/3,
    fail_ws_delivery/3, ack_ws_deliveries/2, ws_delivery_health/0,
    acquire_partition_lease/3, renew_partition_lease/4, partition_write_fence/3,
    partition_route/1, rebuild_partition_routes/2, age_partition_route/1]).

%% tx 包装保持 opaque，避免调用方保存连接 PID 或在事务闭包之外继续使用连接。
-opaque tx() :: {slg_store_tx, pid()}.
-type store_error() :: slg_store_error:store_error().
-type query_result() :: ok | {ok, [binary()], [[term()]]}.
-type partition_id() :: {pos_integer(), non_neg_integer(), non_neg_integer()}.
-type partition_route() :: #{partition_id := partition_id(), owner_id := binary(),
    epoch := pos_integer(), remaining_seconds => non_neg_integer(),
    %% acquire/renew 的节点内调用可附带观察点；partition_route/rebuild 返回前会移除。
    observed_at_ms => integer()}.

-export_type([tx/0, store_error/0, query_result/0, partition_id/0, partition_route/0]).

-spec health() -> map().
health() ->
    Storage = slg_store_pool:health(),
    ConnectionsReady = maps:get(enabled, Storage, false) andalso
        maps:get(mysql_connections, Storage, 0) =:= slg_store_config:mysql_pool_size() andalso
        maps:get(redis_connections, Storage, 0) =:= slg_store_config:redis_pool_size(),
    SchemaStatus = case ConnectionsReady of
        true -> slg_store_migrator:schema_status();
        false -> unavailable
    end,
    Ready = ConnectionsReady andalso SchemaStatus =:= ready,
    (slg_core_api:health())#{application => slg_store, storage => Storage,
        schema_status => SchemaStatus, ready => Ready}.

%% @doc 返回配置的 MySQL 准入容量，不暴露连接 PID 或内部 pool 结构。
%% 上层后台任务可据此保留前台查询容量；实际可用性仍以每次 checkout 结果为准。
-spec mysql_pool_capacity() -> pos_integer().
mysql_pool_capacity() -> slg_store_config:mysql_pool_size().

%% @doc 在调用者的总时限内完成准入、SELECT 1 和 lease 释放。该入口只供
%% readiness 使用，避免远端 erpc 超时后仍以普通查询时限占用连接。
-spec mysql_readiness(pos_integer()) -> query_result() | {error, store_error()}.
mysql_readiness(TimeoutMs) when is_integer(TimeoutMs), TimeoutMs > 0 ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    case slg_store_pool:checkout_mysql(TimeoutMs) of
        {ok, Lease} ->
            try
                Remaining = max(1, Deadline - erlang:monotonic_time(millisecond)),
                execute_query(slg_store_pool:connection(Lease), <<"SELECT 1">>, [], Remaining)
            after
                ReleaseBudget = max(1, Deadline - erlang:monotonic_time(millisecond)),
                slg_store_pool:release(Lease, ReleaseBudget)
            end;
        {error, Reason} -> {error, checkout_error(mysql, Reason)}
    end.

-spec query(iodata(), [term()]) -> query_result() | {error, store_error()}.
query(Sql, Params) ->
    %% lease 覆盖一次完整查询，after 保证超时、异常和正常返回都释放容量。
    case slg_store_pool:checkout_mysql() of
        {ok, Lease} ->
            try execute_query(slg_store_pool:connection(Lease), Sql, Params)
            after slg_store_pool:release(Lease)
            end;
        {error, Reason} -> {error, checkout_error(mysql, Reason)}
    end.

-spec query(tx(), iodata(), [term()]) -> query_result() | {error, store_error()}.
query({slg_store_tx, Connection}, Sql, Params) when is_pid(Connection) ->
    execute_query(Connection, Sql, Params).

-spec transaction(fun((tx()) -> {ok, term()} | {error, term()})) ->
    {ok, term()} | {error, store_error() | term()}.
transaction(Fun) when is_function(Fun, 1) ->
    case slg_store_pool:checkout_mysql() of
        {ok, Lease} ->
            try execute_transaction(slg_store_pool:connection(Lease), Fun)
            after slg_store_pool:release(Lease)
            end;
        {error, Reason} -> {error, checkout_error(mysql, Reason)}
    end.

-spec redis([iodata()]) -> {ok, term()} | {error, store_error()}.
redis(Command) when is_list(Command) ->
    Started = erlang:monotonic_time(),
    Result = case slg_store_pool:checkout_redis() of
        {ok, Lease} ->
            try execute_redis(slg_store_pool:connection(Lease), Command)
            after slg_store_pool:release(Lease)
            end;
        {error, Reason} -> {error, checkout_error(redis, Reason)}
    end,
    slg_store_metrics:observe(redis, metric_result(Result), Started),
    Result.

-spec migrate() -> {ok, [non_neg_integer()]} | {error, term()}.
migrate() -> slg_store_migrator:run().

-spec enqueue_outbox(tx(), map()) -> ok | {error, term()}.
enqueue_outbox(Tx, Event) -> slg_store_outbox:enqueue(Tx, Event).

-spec enqueue_task(tx(), map()) -> {ok, binary()} | {error, term()}.
enqueue_task(Tx, Task) -> slg_store_tasks:enqueue(Tx, Task).

-spec claim_task(binary(), binary(), pos_integer()) -> {ok, map()} | {error, map()}.
claim_task(TaskId, OwnerId, LeaseSeconds) -> slg_store_tasks:claim(TaskId, OwnerId, LeaseSeconds).

-spec complete_task(binary(), binary(), map()) -> {ok, completed | already_completed} |
    {error, map()}.
complete_task(TaskId, OwnerId, Result) -> slg_store_tasks:complete(TaskId, OwnerId, Result).

-spec retry_task(binary(), binary(), term()) -> {ok, pending | failed} | {error, map()}.
retry_task(TaskId, OwnerId, Reason) -> slg_store_tasks:retry(TaskId, OwnerId, Reason).

-spec recover_tasks(pos_integer()) -> {ok, [binary()]} | {error, map()}.
recover_tasks(Limit) -> slg_store_tasks:recover_expired(Limit).

-spec due_task_ids(pos_integer()) -> {ok, [binary()]} | {error, map()}.
due_task_ids(Limit) -> slg_store_tasks:due_from_mysql(Limit).

-spec active_tasks_for_index(binary() | undefined, pos_integer()) ->
    {ok, [{binary(), non_neg_integer()}]} | {error, map()}.
active_tasks_for_index(AfterId, Limit) -> slg_store_tasks:active_for_index(AfterId, Limit).

-spec task_index_add(binary(), non_neg_integer()) -> ok | {error, store_error()}.
task_index_add(TaskId, Deadline) when is_binary(TaskId), is_integer(Deadline), Deadline >= 0 ->
    case redis([<<"ZADD">>, task_index_key(), integer_to_binary(Deadline), TaskId]) of
        {ok, _} -> ok;
        {error, Reason} -> {error, Reason}
    end;
task_index_add(_TaskId, _Deadline) ->
    {error, #{class => validation, code => redis_task_index, retryable => false}}.

-spec task_index_remove(binary()) -> ok | {error, store_error()}.
task_index_remove(TaskId) when is_binary(TaskId) ->
    case redis([<<"ZREM">>, task_index_key(), TaskId]) of
        {ok, _} -> ok;
        {error, Reason} -> {error, Reason}
    end;
task_index_remove(_TaskId) ->
    {error, #{class => validation, code => redis_task_index, retryable => false}}.

-spec task_candidates(non_neg_integer(), pos_integer()) -> {ok, [binary()]} | {error, store_error()}.
task_candidates(NowSeconds, Limit) when is_integer(NowSeconds), NowSeconds >= 0,
        is_integer(Limit), Limit > 0, Limit =< 1000 ->
    Command = [<<"ZRANGEBYSCORE">>, task_index_key(), <<"-inf">>,
        integer_to_binary(NowSeconds), <<"LIMIT">>, <<"0">>, integer_to_binary(Limit)],
    case redis(Command) of
        {ok, Members} when is_list(Members) -> {ok, [to_binary(Member) || Member <- Members]};
        {ok, undefined} -> {ok, []};
        {ok, _Other} -> {error, #{class => command_failed, backend => redis,
            code => invalid_task_index, retryable => false}};
        {error, Reason} -> {error, Reason}
    end;
task_candidates(_NowSeconds, _Limit) ->
    {error, #{class => validation, code => redis_task_scan, retryable => false}}.

-spec rebuild_task_index() -> {ok, non_neg_integer()} | {error, term()}.
rebuild_task_index() ->
    case redis([<<"DEL">>, task_index_key()]) of
        {ok, _} -> rebuild_task_index(undefined, 0);
        {error, Reason} -> {error, Reason}
    end.

-spec task_state(binary()) -> {ok, map()} | {error, map()}.
task_state(TaskId) -> slg_store_tasks:state(TaskId).

-spec claim_outbox(binary(), pos_integer(), pos_integer()) -> {ok, [map()]} | {error, term()}.
claim_outbox(OwnerId, LeaseSeconds, Limit) ->
    slg_store_outbox:claim_pending(OwnerId, LeaseSeconds, Limit).

%% 只允许 durable consumer 在处理结果落库后确认；不能把进程消息发送当作已发布。
-spec mark_outbox_published(binary(), binary()) -> ok | {error, map()}.
mark_outbox_published(EventId, OwnerId) -> slg_store_outbox:mark_published(EventId, OwnerId).

-spec retry_outbox(binary(), binary(), term()) -> {ok, pending | failed} | {error, map()}.
retry_outbox(EventId, OwnerId, Reason) -> slg_store_outbox:retry(EventId, OwnerId, Reason).

%% @doc 从权威 outbox 行投影 delivery，并在同一事务最后执行 outbox claim fence。
-spec project_ws_delivery(binary(), binary()) -> {ok, map()} | {error, map()}.
project_ws_delivery(EventId, OwnerId) -> slg_store_ws_delivery:project(EventId, OwnerId).

-spec claim_ws_deliveries(binary(), pos_integer(), pos_integer()) ->
    {ok, [map()]} | {error, map()}.
claim_ws_deliveries(OwnerId, LeaseSeconds, Limit) ->
    slg_store_ws_delivery:claim(OwnerId, LeaseSeconds, Limit).

%% 临时离线、背压或网络失败只释放 claim 并有界退避，不消耗为永久 failed。
-spec release_ws_delivery(pos_integer(), binary(), term()) ->
    {ok, pending | acked | failed} | {error, map()}.
release_ws_delivery(DeliveryId, OwnerId, Reason) ->
    slg_store_ws_delivery:release(DeliveryId, OwnerId, Reason).

-spec fail_ws_delivery(pos_integer(), binary(), term()) ->
    {ok, failed | acked} | {error, map()}.
fail_ws_delivery(DeliveryId, OwnerId, Reason) ->
    slg_store_ws_delivery:fail(DeliveryId, OwnerId, Reason).

%% Client ACK 不依赖发送 claim 仍有效；认证 player_id 是跨断线/接管后的权限 fence。
-spec ack_ws_deliveries(pos_integer(), [pos_integer()]) -> {ok, map()} | {error, map()}.
ack_ws_deliveries(PlayerId, DeliveryIds) -> slg_store_ws_delivery:ack(PlayerId, DeliveryIds).

-spec ws_delivery_health() -> map() | {error, map()}.
ws_delivery_health() -> slg_store_ws_delivery:health().

%% Partition facade 只接受稳定三元 ID、可序列化 owner incarnation 与 epoch。
-spec acquire_partition_lease(partition_id(), binary(), pos_integer()) ->
    {ok, partition_route()} | {error, map()}.
acquire_partition_lease(PartitionId, OwnerId, DurationSeconds) ->
    slg_store_partition_lease:acquire(PartitionId, OwnerId, DurationSeconds).

-spec renew_partition_lease(partition_id(), binary(), pos_integer(), pos_integer()) ->
    {ok, partition_route()} | {error, map()}.
renew_partition_lease(PartitionId, OwnerId, Epoch, DurationSeconds) ->
    slg_store_partition_lease:renew(PartitionId, OwnerId, Epoch, DurationSeconds).

-spec partition_write_fence(partition_id(), binary(), pos_integer()) ->
    {ok, pos_integer()} | {error, map()}.
partition_write_fence(PartitionId, OwnerId, Epoch) ->
    slg_store_partition_lease:fence(PartitionId, OwnerId, Epoch).

-spec partition_route(partition_id()) -> {ok, partition_route()} | {error, map()}.
partition_route(PartitionId) -> slg_store_partition_lease:route(PartitionId).

-spec rebuild_partition_routes(undefined | partition_id(),
    pos_integer()) -> {ok, map()} | {error, map()}.
rebuild_partition_routes(After, Limit) ->
    slg_store_partition_lease:scan_and_rebuild(After, Limit).

%% @doc lease worker 返回后必须再次扣除阻塞 I/O 耗时；world 只依赖本 facade 的公开契约。
-spec age_partition_route(partition_route()) -> partition_route().
age_partition_route(Route) -> slg_store_partition_lease:age_route(Route).

-spec execute_query(pid(), iodata(), [term()]) -> query_result() | {error, store_error()}.
execute_query(Connection, Sql, Params) ->
    execute_query(Connection, Sql, Params, slg_store_config:query_timeout()).

-spec execute_query(pid(), iodata(), [term()], pos_integer()) ->
    query_result() | {error, store_error()}.
execute_query(Connection, Sql, Params, TimeoutMs) ->
    Started = erlang:monotonic_time(),
    Result = try mysql:query(Connection, Sql, Params, TimeoutMs) of
        ok -> ok;
        {ok, Columns, Rows} -> {ok, Columns, Rows};
        {error, Reason} -> {error, slg_store_error:mysql(Reason)}
    catch
        exit:_ -> {error, slg_store_error:unavailable(mysql)};
        error:_ -> {error, slg_store_error:mysql(internal_error)}
    end,
    slg_store_metrics:observe(mysql, metric_result(Result), Started),
    Result.

-spec execute_transaction(pid(), fun((tx()) -> {ok, term()} | {error, term()})) ->
    {ok, term()} | {error, term()}.
execute_transaction(Connection, Fun) ->
    Tx = {slg_store_tx, Connection},
    %% 领域主动回滚使用专用 throw 标记，与驱动死锁/断连区分；驱动层最多重试 3 次死锁。
    try mysql:transaction(Connection, fun() ->
            case Fun(Tx) of
                {ok, Value} -> Value;
                {error, Reason} -> throw({slg_store_rollback, Reason})
            end
        end, 3) of
        {atomic, Value} -> {ok, Value};
        {aborted, {throw, {slg_store_rollback, Reason}}} -> {error, Reason};
        {aborted, Reason} -> {error, slg_store_error:mysql(Reason)}
    catch
        %% 连接在开启事务或回滚期间死亡也必须返回 unavailable，不能让调用方进程退出。
        exit:_ -> {error, slg_store_error:unavailable(mysql)};
        error:_ -> {error, slg_store_error:mysql(internal_error)}
    end.

-spec execute_redis(pid(), [iodata()]) -> {ok, term()} | {error, store_error()}.
execute_redis(Connection, Command) ->
    try eredis:q(Connection, Command, slg_store_config:query_timeout()) of
        {ok, Value} -> {ok, Value};
        {error, Reason} -> {error, slg_store_error:redis(Reason)}
    catch
        exit:_ -> {error, slg_store_error:unavailable(redis)}
    end.

-spec checkout_error(mysql | redis, unavailable | busy) -> store_error().
checkout_error(Backend, unavailable) -> slg_store_error:unavailable(Backend);
checkout_error(Backend, busy) -> slg_store_error:busy(Backend).

-spec metric_result(term()) -> ok | error.
metric_result({error, _}) -> error;
metric_result(_) -> ok.

-spec rebuild_task_index(binary() | undefined, non_neg_integer()) ->
    {ok, non_neg_integer()} | {error, term()}.
rebuild_task_index(AfterId, Count) ->
    case active_tasks_for_index(AfterId, 500) of
        {ok, []} -> {ok, Count};
        {ok, Tasks} ->
            case add_task_index_entries(Tasks) of
                ok ->
                    {NextId, _Deadline} = lists:last(Tasks),
                    rebuild_task_index(NextId, Count + length(Tasks));
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec add_task_index_entries([{binary(), non_neg_integer()}]) -> ok | {error, term()}.
add_task_index_entries([]) -> ok;
add_task_index_entries([{TaskId, Deadline} | Rest]) ->
    case task_index_add(TaskId, Deadline) of
        ok -> add_task_index_entries(Rest);
        {error, Reason} -> {error, Reason}
    end.

-spec task_index_key() -> binary().
task_index_key() ->
    %% 测试可为单一隔离 schema 派生 namespace；production 默认键保持线性兼容。
    case application:get_env(slg_store, task_index_key, <<"slg:tasks:deadline:v1">>) of
        Key when is_binary(Key), byte_size(Key) > 0 -> Key;
        Key when is_list(Key), Key =/= [] -> unicode:characters_to_binary(Key)
    end.

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).
