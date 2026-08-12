-module(slg_store_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([migration_and_outbox/1, transaction_rollback/1, redis_round_trip/1,
    bounded_mysql_admission/1, transaction_connection_loss/1,
    supervised_connection_recovery/1, migration_ddl_recovery/1,
    outbox_claim_migration_recovery/1, building_upgrade_migration_recovery/1]).

-spec all() -> [atom()].
all() -> [migration_and_outbox, transaction_rollback, redis_round_trip,
    bounded_mysql_admission, transaction_connection_loss, supervised_connection_recovery,
    migration_ddl_recovery, outbox_claim_migration_recovery,
    building_upgrade_migration_recovery].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case os:getenv("SLG_REAL_DB_TESTS") of
        "true" ->
            ok = ensure_loaded(slg_core),
            ok = ensure_loaded(slg_store),
            ok = application:set_env(slg_core, game_config_file,
                filename:join([workspace_root(), "apps", "slg_core", "priv", "game.v1.json"])),
            ok = application:set_env(slg_store, migration_directory,
                filename:join([workspace_root(), "apps", "slg_store", "priv", "migrations"])),
            {ok, _} = application:ensure_all_started(slg_store),
            ok = wait_until(fun storage_ready/0, 10000),
            {ok, _Applied} = slg_store_api:migrate(),
            Config;
        _ ->
            {skip, "set SLG_REAL_DB_TESTS=true to run datastore integration tests"}
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    _ = application:stop(slg_store),
    ok.

-spec ensure_loaded(atom()) -> ok.
ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

-spec workspace_root() -> file:filename_all().
workspace_root() ->
    Beam = code:which(?MODULE),
    filename:dirname(filename:dirname(filename:dirname(filename:dirname(filename:dirname(
        filename:dirname(Beam)))))).

-spec migration_and_outbox(list()) -> ok.
migration_and_outbox(_Config) ->
    {ok, []} = slg_store_api:migrate(),
    ready = slg_store_migrator:schema_status(),
    #{ready := true, schema_status := ready} = slg_store_api:health(),
    {ok, _Columns, [[MigrationCount]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM schema_migrations">>, []
    ),
    true = MigrationCount >= 6,
    EventId = unique_id("outbox"),
    Event = event(EventId),
    {ok, ok} = slg_store_api:transaction(fun(Tx) ->
        case slg_store_api:enqueue_outbox(Tx, Event) of
            ok -> {ok, ok};
            {error, Reason} -> {error, Reason}
        end
    end),
    {ok, _EventColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM outbox_events WHERE event_id = ?">>, [EventId]
    ),
    {ok, _DuplicateError} = duplicate_outbox(Event),
    ok = slg_store_api:query(<<"DELETE FROM outbox_events WHERE event_id = ?">>, [EventId]),
    ok.

%% 模拟 MySQL DDL 已提交、schema_migrations 记录尚未写入时进程退出。
%% 重跑必须验证现有约束定义并补记版本，而不是被 duplicate constraint 永久卡住。
-spec migration_ddl_recovery(list()) -> ok.
migration_ddl_recovery(_Config) ->
    {ok, _Columns, [[Name, Checksum]]} = slg_store_api:query(
        <<"SELECT name, checksum FROM schema_migrations WHERE version = 15">>, []),
    try
        ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 15">>, []),
        pending = slg_store_migrator:schema_status(),
        {ok, [15]} = slg_store_api:migrate(),
        ready = slg_store_migrator:schema_status()
    after
        ok = slg_store_api:query(
            <<"INSERT INTO schema_migrations (version, name, checksum) VALUES (15, ?, ?) "
                "ON DUPLICATE KEY UPDATE name = VALUES(name), checksum = VALUES(checksum)">>,
            [Name, Checksum])
    end,
    ok.

%% 017 是非幂等 ALTER；模拟 DDL 已提交但版本记录缺失，验证效果检查可以补记版本。
-spec outbox_claim_migration_recovery(list()) -> ok.
outbox_claim_migration_recovery(_Config) ->
    {ok, _Columns, [[Name, Checksum]]} = slg_store_api:query(
        <<"SELECT name, checksum FROM schema_migrations WHERE version = 17">>, []),
    try
        ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 17">>, []),
        pending = slg_store_migrator:schema_status(),
        {ok, [17]} = slg_store_api:migrate(),
        ready = slg_store_migrator:schema_status()
    after
        ok = slg_store_api:query(
            <<"INSERT INTO schema_migrations (version, name, checksum) VALUES (17, ?, ?) "
                "ON DUPLICATE KEY UPDATE name = VALUES(name), checksum = VALUES(checksum)">>,
            [Name, Checksum])
    end,
    ok.

%% 018 的 ALTER 已提交但版本记录缺失时，恢复检查必须在 city_buildings 上识别约束，
%% 直接补记 migration，而不能再次执行 ADD COLUMN/CONSTRAINT。
-spec building_upgrade_migration_recovery(list()) -> ok.
building_upgrade_migration_recovery(_Config) ->
    {ok, _Columns, [[Name, Checksum]]} = slg_store_api:query(
        <<"SELECT name, checksum FROM schema_migrations WHERE version = 18">>, []),
    try
        ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 18">>, []),
        pending = slg_store_migrator:schema_status(),
        {ok, [18]} = slg_store_api:migrate(),
        ready = slg_store_migrator:schema_status()
    after
        ok = slg_store_api:query(
            <<"INSERT INTO schema_migrations (version, name, checksum) VALUES (18, ?, ?) "
                "ON DUPLICATE KEY UPDATE name = VALUES(name), checksum = VALUES(checksum)">>,
            [Name, Checksum])
    end,
    ok.

-spec transaction_rollback(list()) -> ok.
transaction_rollback(_Config) ->
    EventId = unique_id("rollback"),
    {error, expected_rollback} = slg_store_api:transaction(fun(Tx) ->
        ok = slg_store_api:enqueue_outbox(Tx, event(EventId)),
        {error, expected_rollback}
    end),
    {ok, _Columns, [[0]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM outbox_events WHERE event_id = ?">>, [EventId]
    ),
    ok.

-spec redis_round_trip(list()) -> ok.
redis_round_trip(_Config) ->
    Key = unique_id("redis"),
    {ok, <<"OK">>} = slg_store_api:redis([<<"SET">>, Key, <<"value">>, <<"EX">>, <<"30">>]),
    {ok, <<"value">>} = slg_store_api:redis([<<"GET">>, Key]),
    {ok, _} = slg_store_api:redis([<<"DEL">>, Key]),
    ok.

-spec bounded_mysql_admission(list()) -> ok.
bounded_mysql_admission(_Config) ->
    Parent = self(),
    PoolSize = slg_store_config:mysql_pool_size(),
    Workers = [spawn_monitor(fun() -> hold_transaction(Parent) end)
        || _ <- lists:seq(1, PoolSize)],
    WorkerPids = [Pid || {Pid, _MonitorRef} <- Workers],
    ok = await_messages(transaction_held, PoolSize, 5000),
    Started = erlang:monotonic_time(millisecond),
    {error, #{class := busy, backend := mysql, retryable := true}} =
        slg_store_api:query(<<"SELECT 1">>, []),
    true = erlang:monotonic_time(millisecond) - Started < 1000,
    lists:foreach(fun(Pid) -> Pid ! release_transaction end, WorkerPids),
    ok = await_worker_results(Workers, 5000),
    ok.

-spec transaction_connection_loss(list()) -> ok.
transaction_connection_loss(_Config) ->
    Parent = self(),
    {Worker, MonitorRef} = spawn_monitor(fun() ->
        Result = slg_store_api:transaction(fun(_Tx) ->
            Parent ! transaction_held,
            receive continue_after_connection_loss -> {ok, should_not_commit} end
        end),
        Parent ! {connection_loss_result, Result}
    end),
    ok = await_messages(transaction_held, 1, 5000),
    Connections = slg_store_mysql_pool_sup:connection_pids(),
    lists:foreach(fun(Connection) -> exit(Connection, kill) end, Connections),
    Worker ! continue_after_connection_loss,
    receive
        {connection_loss_result,
                {error, #{class := unavailable, backend := mysql, retryable := true}}} -> ok
    after 5000 ->
        ct:fail(transaction_connection_loss_not_normalized)
    end,
    receive
        {'DOWN', MonitorRef, process, Worker, normal} -> ok;
        {'DOWN', MonitorRef, process, Worker, Reason} -> ct:fail({transaction_worker_crashed, Reason})
    after 5000 ->
        ct:fail(transaction_worker_did_not_stop)
    end,
    ok = wait_until(fun storage_ready/0, 10000),
    ok.

-spec supervised_connection_recovery(list()) -> ok.
supervised_connection_recovery(_Config) ->
    MysqlConnections = slg_store_mysql_pool_sup:connection_pids(),
    RedisConnections = slg_store_redis_pool_sup:connection_pids(),
    [Mysql | _] = MysqlConnections,
    [Redis | _] = RedisConnections,
    exit(Mysql, kill),
    exit(Redis, kill),
    ok = wait_until(fun() ->
        CurrentMysql = slg_store_mysql_pool_sup:connection_pids(),
        CurrentRedis = slg_store_redis_pool_sup:connection_pids(),
        length(CurrentMysql) =:= length(MysqlConnections) andalso
            length(CurrentRedis) =:= length(RedisConnections) andalso
            not lists:member(Mysql, CurrentMysql) andalso
            not lists:member(Redis, CurrentRedis)
    end, 10000),
    {ok, _Columns, [[1]]} = slg_store_api:query(<<"SELECT 1">>, []),
    {ok, <<"PONG">>} = slg_store_api:redis([<<"PING">>]),
    ok.

-spec duplicate_outbox(map()) -> {ok, map()}.
duplicate_outbox(Event) ->
    case slg_store_api:transaction(fun(Tx) ->
        case slg_store_api:enqueue_outbox(Tx, Event) of
            ok -> {ok, unexpected_success};
            {error, Error} -> {error, Error}
        end
    end) of
        {error, #{class := constraint} = Error} -> {ok, Error};
        Other -> ct:fail({unexpected_duplicate_result, Other})
    end.

-spec storage_ready() -> boolean().
storage_ready() ->
    Health = slg_store_pool:health(),
    maps:get(mysql_connections, Health, 0) =:= slg_store_config:mysql_pool_size() andalso
        maps:get(redis_connections, Health, 0) =:= slg_store_config:redis_pool_size().

-spec hold_transaction(pid()) -> ok.
hold_transaction(Parent) ->
    Result = slg_store_api:transaction(fun(_Tx) ->
        Parent ! transaction_held,
        receive release_transaction -> {ok, released} end
    end),
    Parent ! {held_transaction_result, self(), Result},
    ok.

-spec await_messages(term(), non_neg_integer(), non_neg_integer()) -> ok.
await_messages(_Message, 0, _Timeout) -> ok;
await_messages(Message, Remaining, Timeout) ->
    receive
        Message -> await_messages(Message, Remaining - 1, Timeout)
    after Timeout ->
        ct:fail({message_timeout, Message, Remaining})
    end.

-spec await_worker_results([{pid(), reference()}], non_neg_integer()) -> ok.
await_worker_results([], _Timeout) -> ok;
await_worker_results([{Pid, MonitorRef} | Rest], Timeout) ->
    receive
        {held_transaction_result, Pid, {ok, released}} -> ok
    after Timeout ->
        ct:fail({held_transaction_result_timeout, Pid})
    end,
    receive
        {'DOWN', MonitorRef, process, Pid, normal} -> await_worker_results(Rest, Timeout);
        {'DOWN', MonitorRef, process, Pid, Reason} -> ct:fail({held_transaction_crashed, Pid, Reason})
    after Timeout ->
        ct:fail({held_transaction_down_timeout, Pid})
    end.

-spec wait_until(fun(() -> boolean()), non_neg_integer()) -> ok | {error, timeout}.
wait_until(_Predicate, Remaining) when Remaining =< 0 -> {error, timeout};
wait_until(Predicate, Remaining) ->
    case Predicate() of
        true -> ok;
        false ->
            timer:sleep(100),
            wait_until(Predicate, Remaining - 100)
    end.

-spec event(binary()) -> map().
event(EventId) -> #{
    event_id => EventId,
    aggregate_type => <<"player">>,
    aggregate_id => 1,
    event_type => <<"player.resource.changed">>,
    payload => #{<<"wood">> => 100},
    payload_version => 1,
    correlation_id => unique_id("correlation")
}.

-spec unique_id(string()) -> binary().
unique_id(Prefix) ->
    iolist_to_binary(io_lib:format("~s-~B", [Prefix, erlang:unique_integer([positive])])).
