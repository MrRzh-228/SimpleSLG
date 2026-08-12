-module(slg_store_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([migration_and_outbox/1, transaction_rollback/1, redis_round_trip/1,
    bounded_mysql_admission/1, transaction_connection_loss/1,
    supervised_connection_recovery/1, migration_ddl_recovery/1,
    outbox_claim_migration_recovery/1, building_upgrade_migration_recovery/1,
    tiles_migration_recovery/1, tiles_partial_schema_is_rejected/1,
    tiles_weak_constraints_are_rejected/1]).

-spec all() -> [atom()].
all() -> [migration_and_outbox, transaction_rollback, redis_round_trip,
    bounded_mysql_admission, transaction_connection_loss, supervised_connection_recovery,
    migration_ddl_recovery, outbox_claim_migration_recovery,
    building_upgrade_migration_recovery, tiles_migration_recovery,
    tiles_partial_schema_is_rejected, tiles_weak_constraints_are_rejected].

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
    find_workspace_root(filename:dirname(code:which(?MODULE))).

-spec find_workspace_root(file:filename_all()) -> file:filename_all().
find_workspace_root(Directory) ->
    case filelib:is_regular(filename:join(Directory, "rebar.config")) of
        true -> Directory;
        false -> find_workspace_root(filename:dirname(Directory))
    end.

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

%% 019 使用可重入 CREATE TABLE；DDL 成功但版本记录丢失后，重跑必须安全补记版本。
-spec tiles_migration_recovery(list()) -> ok.
tiles_migration_recovery(_Config) ->
    {ok, _Columns, [[Name, Checksum]]} = slg_store_api:query(
        <<"SELECT name, checksum FROM schema_migrations WHERE version = 19">>, []),
    try
        ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 19">>, []),
        pending = slg_store_migrator:schema_status(),
        {ok, [19]} = slg_store_api:migrate(),
        ready = slg_store_migrator:schema_status()
    after
        ok = slg_store_api:query(
            <<"INSERT INTO schema_migrations (version, name, checksum) VALUES (19, ?, ?) "
                "ON DUPLICATE KEY UPDATE name = VALUES(name), checksum = VALUES(checksum)">>,
            [Name, Checksum])
    end,
    ok.

%% IF NOT EXISTS 遇到同名错误表也会返回成功；迁移器必须验证完整 effect contract，
%% 不能把缺列、缺主键和缺约束的表误记为已应用。
-spec tiles_partial_schema_is_rejected(list()) -> ok.
tiles_partial_schema_is_rejected(_Config) ->
    ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 19">>, []),
    ok = slg_store_api:query(<<"DROP TABLE tiles">>, []),
    ok = slg_store_api:query(
        <<"CREATE TABLE tiles (world_id BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB">>, []),
    try
        {error, {migration_failed, 19, migration_effect_mismatch}} = slg_store_api:migrate(),
        {ok, _Columns, [[0]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 19">>, [])
    after
        ok = slg_store_api:query(<<"DROP TABLE tiles">>, [])
    end,
    {ok, [19]} = slg_store_api:migrate(),
    ready = slg_store_migrator:schema_status(),
    ok.

%% 同名约束并不代表语义相同：扩大 CHECK 接受集合、或把父 world 的删除/更新
%% 改成 CASCADE 都会破坏权威地图不变量，恢复路径必须拒绝且不得补记 version=19。
-spec tiles_weak_constraints_are_rejected(list()) -> ok.
tiles_weak_constraints_are_rejected(_Config) ->
    ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 19">>, []),
    ok = slg_store_api:query(<<"DROP TABLE tiles">>, []),
    try
        ok = slg_store_api:query(weak_tiles_table_sql(<<>>), []),
        ok = assert_tiles_migration_rejected(),
        ok = slg_store_api:query(<<"DROP TABLE tiles">>, []),
        ok = slg_store_api:query(canonical_tiles_table_sql(
            <<" ON DELETE CASCADE ON UPDATE CASCADE">>), []),
        ok = assert_tiles_migration_rejected()
    after
        ok = slg_store_api:query(<<"DROP TABLE tiles">>, [])
    end,
    {ok, [19]} = slg_store_api:migrate(),
    ready = slg_store_migrator:schema_status(),
    ok.

-spec assert_tiles_migration_rejected() -> ok.
assert_tiles_migration_rejected() ->
    {error, {migration_failed, 19, migration_effect_mismatch}} = slg_store_api:migrate(),
    {ok, _Columns, [[0]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 19">>, []),
    ok.

-spec weak_tiles_table_sql(binary()) -> binary().
weak_tiles_table_sql(ForeignKeyRules) ->
    tiles_table_sql(ForeignKeyRules,
        <<"CHECK (terrain_type IN ('plain', 'forest', 'mountain', 'water') "
            "OR terrain_type = 'lava')">>,
        <<"CHECK (((passable = TRUE AND move_cost > 0) OR "
            "(passable = FALSE AND move_cost = 0)) OR passable = passable)">>,
        <<"CHECK (version > 0 OR version = 0)">>).

-spec canonical_tiles_table_sql(binary()) -> binary().
canonical_tiles_table_sql(ForeignKeyRules) ->
    tiles_table_sql(ForeignKeyRules,
        <<"CHECK (terrain_type IN ('plain', 'forest', 'mountain', 'water'))">>,
        <<"CHECK ((passable = TRUE AND move_cost > 0) OR "
            "(passable = FALSE AND move_cost = 0))">>,
        <<"CHECK (version > 0)">>).

-spec tiles_table_sql(binary(), binary(), binary(), binary()) -> binary().
tiles_table_sql(ForeignKeyRules, TerrainCheck, MovementCheck, VersionCheck) ->
    iolist_to_binary([
        <<"CREATE TABLE tiles ("
            "world_id BIGINT UNSIGNED NOT NULL, x INT UNSIGNED NOT NULL, "
            "y INT UNSIGNED NOT NULL, partition_x INT UNSIGNED NOT NULL, "
            "partition_y INT UNSIGNED NOT NULL, terrain_type VARCHAR(16) NOT NULL, "
            "passable BOOLEAN NOT NULL, move_cost INT UNSIGNED NOT NULL, "
            "version BIGINT UNSIGNED NOT NULL DEFAULT 1, "
            "created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), "
            "updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) "
            "ON UPDATE CURRENT_TIMESTAMP(6), PRIMARY KEY (world_id, x, y), "
            "KEY idx_tiles_partition (world_id, partition_x, partition_y, y, x), "
            "CONSTRAINT fk_tiles_world FOREIGN KEY (world_id) REFERENCES worlds(id)">>,
        ForeignKeyRules,
        <<", CONSTRAINT chk_tiles_terrain ">>, TerrainCheck,
        <<", CONSTRAINT chk_tiles_movement ">>, MovementCheck,
        <<", CONSTRAINT chk_tiles_version ">>, VersionCheck,
        <<") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci">>
    ]).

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
