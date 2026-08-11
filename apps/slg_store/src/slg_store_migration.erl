-module(slg_store_migration).

%% @doc 独立部署 migration 入口。业务节点不调用本模块；Compose/发布系统用一次性 job
%% 串行执行 migration，成功后才允许业务节点启动。
-export([run/0]).

-define(STARTUP_TIMEOUT_MS, 60000).
-define(POLL_INTERVAL_MS, 100).

-spec run() -> no_return().
run() ->
    Result = case application:ensure_all_started(slg_store) of
        {ok, _Started} ->
            case wait_for_mysql(?STARTUP_TIMEOUT_MS) of
                ok -> slg_store_api:migrate();
                {error, timeout} -> {error, mysql_startup_timeout}
            end;
        {error, StartReason} -> {error, {store_start_failed, StartReason}}
    end,
    case Result of
        {ok, Applied} ->
            logger:notice(#{event => schema_migration_complete, applied_versions => Applied}),
            init:stop(0);
        {error, MigrationReason} ->
            logger:critical(#{event => schema_migration_failed,
                reason => safe_reason(MigrationReason)}),
            init:stop(1)
    end.

-spec wait_for_mysql(integer()) -> ok | {error, timeout}.
wait_for_mysql(Remaining) when Remaining =< 0 -> {error, timeout};
wait_for_mysql(Remaining) ->
    case maps:get(mysql_connections, slg_store_pool:health(), 0) > 0 of
        true -> ok;
        false ->
            receive after ?POLL_INTERVAL_MS -> ok end,
            wait_for_mysql(Remaining - ?POLL_INTERVAL_MS)
    end.

-spec safe_reason(term()) -> atom().
safe_reason(_Reason) -> migration_failed.
