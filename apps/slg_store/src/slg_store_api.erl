-module(slg_store_api).

%% @doc MySQL/Redis 的稳定公开 facade。
%% 调用在进入驱动 mailbox 前必须先取得有界 lease；连接异常统一转换为可分类错误，
%% 领域进程不应看到驱动 PID、退出信号或内部错误 term。

-export([health/0, query/2, query/3, transaction/1, redis/1, migrate/0,
    enqueue_outbox/2]).

%% tx 包装保持 opaque，避免调用方保存连接 PID 或在事务闭包之外继续使用连接。
-opaque tx() :: {slg_store_tx, pid()}.
-type store_error() :: slg_store_error:store_error().
-type query_result() :: ok | {ok, [binary()], [[term()]]}.

-export_type([tx/0, store_error/0, query_result/0]).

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

-spec execute_query(pid(), iodata(), [term()]) -> query_result() | {error, store_error()}.
execute_query(Connection, Sql, Params) ->
    Started = erlang:monotonic_time(),
    Result = try mysql:query(Connection, Sql, Params, slg_store_config:query_timeout()) of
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
