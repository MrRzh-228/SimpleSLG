-module(slg_store_api).

-export([health/0, query/2, query/3, transaction/1, redis/1, migrate/0,
    enqueue_outbox/2]).

-opaque tx() :: {slg_store_tx, pid()}.
-type store_error() :: slg_store_error:store_error().
-type query_result() :: ok | {ok, [binary()], [[term()]]}.

-export_type([tx/0, store_error/0, query_result/0]).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_store, storage => slg_store_pool:health()}.

-spec query(iodata(), [term()]) -> query_result() | {error, store_error()}.
query(Sql, Params) ->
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
