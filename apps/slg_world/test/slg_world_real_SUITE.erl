-module(slg_world_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([persistent_map_bootstrap/1, partition_restart_rebuilds_projection/1,
    database_projection_drift_is_not_overwritten/1, map_view_returns_buildings/1]).

-spec all() -> [atom()].
all() -> [persistent_map_bootstrap, partition_restart_rebuilds_projection,
    database_projection_drift_is_not_overwritten, map_view_returns_buildings].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case os:getenv("SLG_REAL_DB_TESTS") of
        "true" ->
            Root = workspace_root(),
            ok = ensure_loaded(slg_core),
            ok = ensure_loaded(slg_store),
            ok = ensure_loaded(slg_world),
            ok = application:set_env(slg_core, game_config_file,
                filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])),
            ok = application:set_env(slg_store, migration_directory,
                filename:join([Root, "apps", "slg_store", "priv", "migrations"])),
            ok = application:set_env(slg_world, bootstrap_mode, persistent),
            ok = application:set_env(slg_world, bootstrap_retry_ms, 100),
            {ok, _} = application:ensure_all_started(slg_store),
            ok = eventually(fun storage_ready/0, 10000),
            {ok, _Applied} = slg_store_api:migrate(),
            {ok, _} = application:ensure_all_started(slg_world),
            ok = eventually(fun() -> maps:get(ready, slg_world_api:health(), false) end,
                120000),
            Config;
        _ -> {skip, "set SLG_REAL_DB_TESTS=true to run world datastore tests"}
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    _ = application:stop(slg_world),
    _ = application:stop(slg_store),
    ok.

-spec persistent_map_bootstrap(list()) -> ok.
persistent_map_bootstrap(_Config) ->
    {ok, _Columns, [[65536]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM tiles WHERE world_id = 1">>, []),
    64 = slg_world_partition_sup:partition_count(),
    {ok, #{min_x := 29, min_y := 29, max_x := 33, max_y := 33,
            tiles := Tiles}} = slg_world_api:get_map_view(1, 31, 31, 2),
    25 = length(Tiles),
    true = lists:all(fun(#{terrain_type := Type, passable := Passable,
            move_cost := Cost}) ->
        lists:member(Type, [<<"plain">>, <<"forest">>, <<"mountain">>, <<"water">>])
            andalso ((Passable andalso Cost > 0) orelse
                (not Passable andalso Cost =:= 0))
    end, Tiles),
    ok.

-spec partition_restart_rebuilds_projection(list()) -> ok.
partition_restart_rebuilds_projection(_Config) ->
    PartitionId = {1, 0, 0},
    {ok, OldPid} = slg_world_partition_sup:partition_pid(PartitionId),
    exit(OldPid, kill),
    ok = eventually(fun() ->
        case slg_world_partition_sup:partition_pid(PartitionId) of
            {ok, NewPid} -> NewPid =/= OldPid andalso is_process_alive(NewPid);
            _ -> false
        end
    end, 5000),
    {ok, #{tiles := Tiles}} = slg_world_api:get_map_view(1, 0, 0, 1),
    4 = length(Tiles),
    ok.

%% MySQL 中已发布 version 是 canonical 快照的一部分；发现漂移时 bootstrap 只能
%% not-ready 并保留现场，不能用 INSERT IGNORE 或生成结果静默覆盖权威行。
-spec database_projection_drift_is_not_overwritten(list()) -> ok.
database_projection_drift_is_not_overwritten(_Config) ->
    ok = application:stop(slg_world),
    ok = slg_store_api:query(
        <<"UPDATE tiles SET version = 2 WHERE world_id = 1 AND x = 0 AND y = 0">>, []),
    try
        {ok, _} = application:ensure_all_started(slg_world),
        ok = eventually(fun() ->
            case slg_world_api:health() of
                #{ready := false, bootstrap := #{status := retrying,
                        last_error := projection_drift}} -> true;
                _ -> false
            end
        end, 10000),
        {ok, _Columns, [[2]]} = slg_store_api:query(
            <<"SELECT version FROM tiles WHERE world_id = 1 AND x = 0 AND y = 0">>, [])
    after
        ok = slg_store_api:query(
            <<"UPDATE tiles SET version = 1 WHERE world_id = 1 AND x = 0 AND y = 0">>, [])
    end,
    ok = eventually(fun() -> maps:get(ready, slg_world_api:health(), false) end, 10000),
    ok.

%% map.view 读取与 tile 投影不同的可变占用事实；这里直接更新已提交的 MySQL 行，
%% 验证不会依赖 Partition ETS 刷新，且 constructing/completed 状态均能随视野返回。
-spec map_view_returns_buildings(list()) -> ok.
map_view_returns_buildings(_Config) ->
    Suffix = integer_to_binary(erlang:unique_integer([positive, monotonic])),
    Base = 2000000000000 + erlang:unique_integer([positive, monotonic]) * 10,
    AccountId = Base, PlayerId = Base + 1,
    AccountName = <<"map-view-account-", Suffix/binary>>,
    PlayerName = <<"map-view-player-", Suffix/binary>>,
    TaskId = <<"map-view-task-", Suffix/binary>>,
    X = 250, Y = 250,
    ok = slg_store_api:query(<<"INSERT INTO accounts (id, account_name, password_hash) "
        "VALUES (?, ?, ?)">>, [AccountId, AccountName, binary:copy(<<"x">>, 60)]),
    ok = slg_store_api:query(<<"INSERT INTO players "
        "(id, account_id, world_id, player_name, player_name_normalized) "
        "VALUES (?, ?, 1, ?, ?)">>, [PlayerId, AccountId, PlayerName, PlayerName]),
    try
        ok = slg_store_api:query(<<"INSERT INTO world_buildings "
            "(world_id, player_id, x, y, partition_x, partition_y, building_type, state, "
            "task_id, owner_epoch, started_at, finish_at) VALUES "
            "(1, ?, ?, ?, 7, 7, 'fort', 'constructing', ?, 1, UTC_TIMESTAMP(6), "
            "DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 120 SECOND))">>, [PlayerId, X, Y, TaskId]),
        {ok, #{buildings := [#{player_id := PlayerId, x := X, y := Y,
            building_type := <<"fort">>, state := <<"constructing">>}]}} =
            slg_world_api:get_map_view(1, X, Y, 0),
        ok = slg_store_api:query(<<"UPDATE world_buildings SET state = 'completed' "
            "WHERE task_id = ?">>, [TaskId]),
        {ok, #{buildings := [#{state := <<"completed">>}]}} =
            slg_world_api:get_map_view(1, X, Y, 0)
    after
        _ = slg_store_api:query(<<"DELETE FROM world_buildings WHERE task_id = ?">>, [TaskId]),
        _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
        _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId])
    end,
    ok.

-spec storage_ready() -> boolean().
storage_ready() ->
    #{storage := Storage} = slg_store_api:health(),
    maps:get(mysql_connections, Storage, 0) > 0 andalso
        maps:get(redis_connections, Storage, 0) > 0.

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

-spec eventually(fun(() -> boolean()), integer()) -> ok | {error, timeout}.
eventually(_Predicate, Remaining) when Remaining =< 0 -> {error, timeout};
eventually(Predicate, Remaining) ->
    case Predicate() of
        true -> ok;
        false ->
            receive after 100 -> ok end,
            eventually(Predicate, Remaining - 100)
    end.
