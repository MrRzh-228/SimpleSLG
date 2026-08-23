-module(slg_world_build_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([world_build_migration/1, migration_interrupted_recovery/1,
    migration_drift_rejected/1, concurrent_same_tile_single_winner/1,
    command_replay_and_atomicity/1, duplicate_completion/1,
    map_building_query_tracks_lifecycle/1,
    lease_expiry_at_final_mutation/1, completion_fences_expired_claim/1,
    scheduler_to_owner_completion/1, old_epoch_new_owner/1,
    redis_task_index_recovery/1, status_query_is_player_scoped/1]).

all() -> [world_build_migration, migration_interrupted_recovery,
    migration_drift_rejected, concurrent_same_tile_single_winner,
    command_replay_and_atomicity, duplicate_completion,
    map_building_query_tracks_lifecycle,
    lease_expiry_at_final_mutation, completion_fences_expired_claim,
    scheduler_to_owner_completion, old_epoch_new_owner,
    redis_task_index_recovery, status_query_is_player_scoped].

init_per_suite(Config) ->
    case {os:getenv("SLG_REAL_DB_TESTS"), os:getenv("SLG_STAGE11_SCHEMA"),
            os:getenv("SLG_MYSQL_DATABASE")} of
        {"true", Schema, Schema} when Schema =/= false ->
            Root = workspace_root(),
            ok = ensure_loaded(slg_core), ok = ensure_loaded(slg_store),
            ok = application:set_env(slg_core, game_config_file,
                filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])),
            ok = application:set_env(slg_store, migration_directory,
                filename:join([Root, "apps", "slg_store", "priv", "migrations"])),
            TaskKey = unicode:characters_to_binary("slg:stage11:" ++ Schema ++ ":tasks"),
            ok = application:set_env(slg_store, task_index_key, TaskKey),
            {ok, _} = application:ensure_all_started(slg_store),
            ok = eventually(fun storage_ready/0, 10000),
            {ok, _} = slg_store_api:migrate(),
            ok = ensure_world(),
            [{task_key, TaskKey} | Config];
        {"true", _, _} ->
            {skip, "set identical SLG_STAGE11_SCHEMA and SLG_MYSQL_DATABASE"};
        _ -> {skip, "set SLG_REAL_DB_TESTS=true and isolated stage11 schema"}
    end.

end_per_suite(Config) ->
    _ = slg_store_api:redis([<<"DEL">>, proplists:get_value(task_key, Config)]),
    _ = application:stop(slg_store), ok.

world_build_migration(_Config) ->
    {ok, _, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 21">>, []),
    {ok, _, [[0, PositionColumns]]} = slg_store_api:query(
        <<"SELECT non_unique, GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') "
            "FROM information_schema.statistics WHERE table_schema = DATABASE() "
            "AND table_name = 'world_buildings' AND index_name = "
            "'uk_world_buildings_position' GROUP BY non_unique">>, []),
    <<"world_id,x,y">> = to_binary(PositionColumns),
    ok.

migration_interrupted_recovery(_Config) ->
    ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 21">>, []),
    {ok, [21]} = slg_store_api:migrate(),
    {ok, _, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 21">>, []),
    ok.

migration_drift_rejected(_Config) ->
    ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 21">>, []),
    ok = slg_store_api:query(<<"DROP TABLE world_buildings">>, []),
    ok = slg_store_api:query(<<"CREATE TABLE world_buildings (id BIGINT PRIMARY KEY)">>, []),
    try
        {error, {migration_failed, 21, migration_effect_mismatch}} =
            slg_store_api:migrate(),
        {ok, _, [[0]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 21">>, [])
    after
        ok = slg_store_api:query(<<"DROP TABLE world_buildings">>, []),
        {ok, [21]} = slg_store_api:migrate()
    end,
    ok.

concurrent_same_tile_single_winner(_Config) ->
    Fixture = fixture("concurrent", 2, 2, 3, 2),
    Other = player_fixture("concurrent-other", 2, 3, Fixture),
    try
        Parent = self(), CommandA = command(Fixture, "a"), CommandB = command(Other, "b"),
        Workers = [spawn_monitor(fun() -> receive go -> ok end,
            Parent ! {build_result, slg_world_build_repository:start_fort(
                maps:get(player_id, F), maps:get(owner_id, F), 1,
                Command, now_seconds(), plan())}
        end) || {F, Command} <- [{Fixture, CommandA}, {Other, CommandB}]],
        lists:foreach(fun({Pid, _}) -> Pid ! go end, Workers),
        Results = [receive {build_result, Result} -> Result after 10000 -> timeout end
            || _ <- Workers],
        1 = length([ok || {ok, _} <- Results]),
        1 = length([ok || {error, #{class := conflict}} <- Results]),
        {ok, _, [[1]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM world_buildings WHERE world_id = 1 AND x = ? AND y = ?">>,
            [maps:get(x, Fixture), maps:get(y, Fixture)]),
        drain_down(length(Workers))
    after cleanup_player(Other), cleanup(Fixture) end.

command_replay_and_atomicity(_Config) ->
    Fixture = fixture("replay", 6, 2, 7, 2), Command = command(Fixture, "same"),
    Other = player_fixture("replay-other", 6, 3, Fixture),
    try
        {ok, First} = start(Fixture, Command),
        {ok, First} = start(Fixture, Command),
        {error, #{class := conflict, code := command_id_reused}} =
            start(Fixture, Command#{x := maps:get(x, Fixture) + 1}),
        {error, #{class := conflict, code := command_id_reused}} =
            start(Other, Command),
        {ok, _, [[1]]} = count(<<"world_buildings">>, Fixture),
        {ok, _, [[1]]} = count(<<"tasks">>, Fixture),
        {ok, _, [[2]]} = count(<<"outbox_events">>, Fixture),
        ok = assert_targeted_outbox(Fixture, 2),
        {ok, _, [[800]]} = slg_store_api:query(
            <<"SELECT amount FROM player_resources WHERE player_id = ? "
                "AND resource_type = 'wood'">>, [maps:get(player_id, Fixture)])
    after cleanup_player(Other), cleanup(Fixture) end.

duplicate_completion(_Config) ->
    Fixture = fixture("complete", 10, 2, 11, 2),
    try
        {ok, #{building := #{building_id := BuildingId, task_id := TaskId}}} =
            start(Fixture, command(Fixture, "complete")),
        ok = make_due(TaskId, BuildingId),
        SchedulerOwner = unique_id("scheduler"),
        {ok, _Task} = slg_store_api:claim_task(TaskId, SchedulerOwner, 30),
        {ok, #{outcome := completed}} = slg_world_build_repository:complete_fort(
            TaskId, SchedulerOwner, maps:get(owner_id, Fixture), 1, BuildingId),
        {ok, #{outcome := already_completed}} = slg_world_build_repository:complete_fort(
            TaskId, <<"replayed-owner">>, maps:get(owner_id, Fixture), 1, BuildingId),
        {ok, _, [[<<"completed">>, 2, <<"succeeded">>]]} = slg_store_api:query(
            <<"SELECT wb.state, wb.version, t.status FROM world_buildings wb "
                "JOIN tasks t ON t.task_id = wb.task_id WHERE wb.id = ?">>, [BuildingId]),
        {ok, _, [[4]]} = count(<<"outbox_events">>, Fixture),
        ok = assert_targeted_outbox(Fixture, 4)
    after cleanup(Fixture) end.

%% 视野查询复用这一只读 repository；建造与完成仍经原有 MySQL 事务，确保返回的状态
%% 是同一条 world_buildings 权威记录而不是测试专用投影。
map_building_query_tracks_lifecycle(_Config) ->
    Fixture = fixture("map-buildings", 12, 6, 13, 6),
    try
        {ok, #{building := #{building_id := BuildingId, task_id := TaskId}}} =
            start(Fixture, command(Fixture, "map-buildings")),
        {ok, [#{building_id := BuildingId, player_id := PlayerId,
            x := 13, y := 6, building_type := <<"fort">>,
            state := <<"constructing">>, finish_at := FinishAt}]} =
            slg_world_build_repository:map_buildings_in_rect(1, 12, 5, 14, 7),
        true = is_integer(PlayerId) andalso PlayerId > 0,
        true = is_integer(FinishAt) andalso FinishAt > 0,
        ok = make_due(TaskId, BuildingId),
        SchedulerOwner = unique_id("map-buildings-scheduler"),
        {ok, _} = slg_store_api:claim_task(TaskId, SchedulerOwner, 30),
        {ok, #{outcome := completed}} = slg_world_build_repository:complete_fort(
            TaskId, SchedulerOwner, maps:get(owner_id, Fixture), 1, BuildingId),
        {ok, [#{building_id := BuildingId, state := <<"completed">>}]} =
            slg_world_build_repository:map_buildings_in_rect(1, 12, 5, 14, 7)
    after cleanup(Fixture) end.

lease_expiry_at_final_mutation(_Config) ->
    Fixture = fixture("expiry", 14, 2, 15, 2), Command = command(Fixture, "expiry"),
    try
        Parent = self(), Partition = maps:get(partition_id, Fixture),
        {Locker, LockerMon} = spawn_monitor(fun() ->
            {ok, ok} = slg_store_api:transaction(fun(Tx) ->
                {WorldId, PX, PY} = Partition,
                {ok, _, [[1]]} = slg_store_api:query(Tx,
                    <<"SELECT epoch FROM partition_leases WHERE world_id = ? "
                        "AND partition_x = ? AND partition_y = ? FOR UPDATE">>,
                    [WorldId, PX, PY]),
                Parent ! lease_locked,
                receive expire -> ok end,
                ok = slg_store_api:query(Tx, <<"UPDATE partition_leases SET lease_until = "
                    "TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE world_id = ? "
                    "AND partition_x = ? AND partition_y = ?">>, [WorldId, PX, PY]),
                {ok, ok}
            end)
        end),
        receive lease_locked -> ok after 5000 -> error(lease_lock_timeout) end,
        {Builder, BuilderMon} = spawn_monitor(fun() -> Parent ! {expired_build,
            start(Fixture, Command)} end),
        Locker ! expire,
        {error, #{class := not_owner}} = receive {expired_build, Result} -> Result
            after 10000 -> timeout end,
        {ok, _, [[0]]} = count(<<"world_buildings">>, Fixture),
        {ok, _, [[0]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM tasks WHERE command_id = ?">>,
            [maps:get(command_id, Command)]),
        {ok, _, [[0]]} = count(<<"outbox_events">>, Fixture),
        {ok, _, [[1000]]} = slg_store_api:query(
            <<"SELECT amount FROM player_resources WHERE player_id = ? "
                "AND resource_type = 'wood'">>, [maps:get(player_id, Fixture)]),
        await_down(Locker, LockerMon), await_down(Builder, BuilderMon)
    after cleanup(Fixture) end.

completion_fences_expired_claim(_Config) ->
    completion_wait_fence("completion-lease", lease),
    completion_wait_fence("completion-claim", claim).

completion_wait_fence(Prefix, Fence) ->
    Fixture = fixture(Prefix, 16, 4, 17, 4),
    try
        {ok, #{building := #{building_id := BuildingId, task_id := TaskId}}} =
            start(Fixture, command(Fixture, Prefix)),
        ok = make_due(TaskId, BuildingId),
        SchedulerOwner = unique_id("scheduler-fence"),
        ClaimSeconds = case Fence of lease -> 30; claim -> 1 end,
        {ok, _} = slg_store_api:claim_task(TaskId, SchedulerOwner, ClaimSeconds),
        Parent = self(), Partition = maps:get(partition_id, Fixture),
        case Fence of
            lease ->
                {WorldId0, PX0, PY0} = Partition,
                ok = slg_store_api:query(<<"UPDATE partition_leases SET lease_until = "
                    "TIMESTAMPADD(SECOND, 1, UTC_TIMESTAMP(6)) WHERE world_id = ? "
                    "AND partition_x = ? AND partition_y = ?">>, [WorldId0, PX0, PY0]);
            claim -> ok
        end,
        {Locker, LockerMon} = spawn_monitor(fun() ->
            {ok, ok} = slg_store_api:transaction(fun(Tx) ->
                {WorldId, PX, PY} = Partition,
                {ok, _, [[1]]} = slg_store_api:query(Tx,
                    <<"SELECT epoch FROM partition_leases WHERE world_id = ? "
                        "AND partition_x = ? AND partition_y = ? FOR UPDATE">>,
                    [WorldId, PX, PY]),
                Parent ! completion_lease_locked,
                receive release_completion -> ok end,
                {ok, ok}
            end)
        end),
        receive completion_lease_locked -> ok after 5000 -> error(lock_timeout) end,
        {Completer, CompleterMon} = spawn_monitor(fun() -> Parent ! {completion_result,
            slg_world_build_repository:complete_fort(TaskId, SchedulerOwner,
                maps:get(owner_id, Fixture), 1, BuildingId)} end),
        %% completion 已锁定 building/task 后在最终 JOIN lease mutation 等待，让数据库 wall
        %% clock 越过一秒 lease/claim；最终 DML 必须观察取得 lease 行锁后的执行时钟。
        receive after 1200 -> ok end,
        Locker ! release_completion,
        {error, #{class := not_owner, code := completion_fence_rejected}} =
            receive {completion_result, Result} -> Result after 10000 -> timeout end,
        {ok, _, [[<<"constructing">>, <<"running">>]]} = slg_store_api:query(
            <<"SELECT wb.state, t.status FROM world_buildings wb JOIN tasks t "
                "ON t.task_id = wb.task_id WHERE wb.id = ?">>, [BuildingId]),
        {ok, _, [[2]]} = count(<<"outbox_events">>, Fixture),
        await_down(Locker, LockerMon), await_down(Completer, CompleterMon)
    after cleanup(Fixture) end.

scheduler_to_owner_completion(_Config) ->
    Fixture = fixture("typed-path", 20, 4, 21, 4),
    Started = start_world_delivery_support(),
    try
        Partition = maps:get(partition_id, Fixture),
        ok = slg_world_partition_sup:start_partition(Partition, []),
        {ok, PartitionPid} = slg_world_partition_sup:partition_pid(Partition),
        PartitionPid ! {slg_world_lease_state, Partition, maps:get(owner_id, Fixture), 1,
            erlang:monotonic_time(millisecond) + 30000},
        ok = eventually(fun() ->
            case slg_world_api:partition_ownership(Partition) of
                {ok, #{ownership := write_owner}} -> true;
                _ -> false
            end
        end, 2000),
        {ok, #{building := #{building_id := BuildingId, task_id := TaskId}}} =
            start(Fixture, command(Fixture, "typed-path")),
        ok = make_due(TaskId, BuildingId),
        SchedulerOwner = unique_id("scheduler-typed"),
        {ok, _} = slg_store_api:claim_task(TaskId, SchedulerOwner, 30),
        {ok, Task} = slg_store_api:task_state(TaskId),
        ok = eventually(fun() -> lists:member(whereis(slg_world_build_task_handler),
            slg_core_task_bus:members(<<"world.fort.complete.v1">>)) end, 2000),
        {ok, Handler} = slg_scheduler_bus:dispatch_task(
            Task#{scheduler_owner_id => SchedulerOwner}),
        Handler = whereis(slg_world_build_task_handler),
        ok = eventually(fun() ->
            case slg_store_api:task_state(TaskId) of
                {ok, #{status := succeeded}} -> true;
                _ -> false
            end
        end, 5000),
        {ok, _, [[<<"completed">>, <<"succeeded">>]]} = slg_store_api:query(
            <<"SELECT wb.state, t.status FROM world_buildings wb JOIN tasks t "
                "ON t.task_id = wb.task_id WHERE wb.id = ?">>, [BuildingId])
    after stop_world_delivery_support(Started), cleanup(Fixture) end.

old_epoch_new_owner(_Config) ->
    Fixture = fixture("takeover", 18, 2, 19, 2),
    try
        OldOwner = maps:get(owner_id, Fixture), Partition = maps:get(partition_id, Fixture),
        ok = expire(Partition), NewOwner = unique_id("new-owner"),
        {ok, #{epoch := 2}} = slg_store_api:acquire_partition_lease(Partition, NewOwner, 30),
        {error, #{class := not_owner}} = slg_world_build_repository:start_fort(
            maps:get(player_id, Fixture), OldOwner, 1, command(Fixture, "old"),
            now_seconds(), plan()),
        {ok, #{building := #{building_id := BuildingId, task_id := TaskId}}} =
            slg_world_build_repository:start_fort(maps:get(player_id, Fixture),
            NewOwner, 2, command(Fixture, "new"), now_seconds(), plan()),
        ok = make_due(TaskId, BuildingId),
        SchedulerOwner = unique_id("scheduler-takeover"),
        {ok, _} = slg_store_api:claim_task(TaskId, SchedulerOwner, 30),
        {error, #{class := not_owner}} = slg_world_build_repository:complete_fort(
            TaskId, SchedulerOwner, OldOwner, 1, BuildingId),
        {ok, _, [[<<"constructing">>, <<"running">>]]} = slg_store_api:query(
            <<"SELECT wb.state, t.status FROM world_buildings wb JOIN tasks t "
                "ON t.task_id = wb.task_id WHERE wb.id = ?">>, [BuildingId]),
        {ok, #{outcome := completed}} = slg_world_build_repository:complete_fort(
            TaskId, SchedulerOwner, NewOwner, 2, BuildingId),
        {ok, _, [[1]]} = count(<<"world_buildings">>, Fixture)
    after cleanup(Fixture) end.

redis_task_index_recovery(_Config) ->
    Fixture = fixture("redis", 22, 2, 23, 2),
    try
        {ok, #{building := #{task_id := TaskId, finish_at := FinishAt}}} =
            start(Fixture, command(Fixture, "redis")),
        ok = slg_store_api:task_index_remove(TaskId),
        {ok, 1} = slg_store_api:rebuild_task_index(),
        {ok, Candidates} = slg_store_api:task_candidates(FinishAt, 100),
        true = lists:member(TaskId, Candidates),
        {ok, _, [[1]]} = count(<<"world_buildings">>, Fixture)
    after cleanup(Fixture) end.

status_query_is_player_scoped(_Config) ->
    Fixture = fixture("status-query", 24, 2, 25, 2),
    try
        {ok, #{building := Started = #{building_id := BuildingId,
                task_id := TaskId}}} = start(Fixture, command(Fixture, "status")),
        PlayerId = maps:get(player_id, Fixture),
        {ok, Started} = slg_world_status_repository:world_building(PlayerId, BuildingId),
        {ok, #{task_id := TaskId, aggregate_type := <<"world_building">>,
            aggregate_id := BuildingId}} =
            slg_world_status_repository:task(PlayerId, TaskId),
        {error, #{class := forbidden, code := world_building_not_found}} =
            slg_world_status_repository:world_building(PlayerId + 1000000, BuildingId),
        {error, #{class := forbidden, code := world_task_not_found}} =
            slg_world_status_repository:task(PlayerId + 1000000, TaskId)
    after cleanup(Fixture) end.

fixture(Prefix, CityX, CityY, X, Y) ->
    Suffix = integer_to_binary(erlang:unique_integer([positive, monotonic])),
    Base = 1000000000000 + erlang:unique_integer([positive, monotonic]) * 10,
    AccountId = Base, PlayerId = Base + 1, CityId = Base + 2,
    AccountName = iolist_to_binary([Prefix, "-account-", Suffix]),
    PlayerName = iolist_to_binary([Prefix, "-player-", Suffix]),
    ok = slg_store_api:query(<<"INSERT INTO accounts "
        "(id, account_name, password_hash) VALUES (?, ?, ?)">>,
        [AccountId, AccountName, binary:copy(<<"x">>, 60)]),
    ok = slg_store_api:query(<<"INSERT INTO players "
        "(id, account_id, world_id, player_name, player_name_normalized) "
        "VALUES (?, ?, 1, ?, ?)">>, [PlayerId, AccountId, PlayerName, PlayerName]),
    ok = slg_store_api:query(<<"INSERT INTO cities "
        "(id, player_id, world_id, city_name, x, y) VALUES (?, ?, 1, 'city', ?, ?)">>,
        [CityId, PlayerId, CityX, CityY]),
    lists:foreach(fun(Type) -> ok = slg_store_api:query(
        <<"INSERT INTO player_resources (player_id, resource_type, amount, capacity, "
            "rate_per_second, last_settled_at) VALUES (?, ?, 1000, 10000, 0, "
            "UTC_TIMESTAMP(6))">>, [PlayerId, Type]) end,
        [<<"wood">>, <<"stone">>, <<"iron">>, <<"food">>]),
    World = slg_world_config:world(), {ok, Partition} = slg_world_map:partition_id(1, X, Y, World),
    {1, PX, PY} = Partition,
    ok = slg_store_api:query(<<"INSERT INTO tiles (world_id, x, y, partition_x, "
        "partition_y, terrain_type, passable, move_cost) VALUES (1, ?, ?, ?, ?, "
        "'plain', TRUE, 1)">>, [X, Y, PX, PY]),
    Owner = unique_id("owner"), {ok, #{epoch := 1}} =
        slg_store_api:acquire_partition_lease(Partition, Owner, 30),
    #{account_id => AccountId, player_id => PlayerId, city_id => CityId,
        owner_id => Owner, partition_id => Partition, x => X, y => Y}.

player_fixture(Prefix, CityX, CityY, Target) ->
    Suffix = integer_to_binary(erlang:unique_integer([positive, monotonic])),
    Base = 1000000000000 + erlang:unique_integer([positive, monotonic]) * 10,
    AccountId = Base, PlayerId = Base + 1, CityId = Base + 2,
    AccountName = iolist_to_binary([Prefix, "-account-", Suffix]),
    PlayerName = iolist_to_binary([Prefix, "-player-", Suffix]),
    ok = slg_store_api:query(<<"INSERT INTO accounts "
        "(id, account_name, password_hash) VALUES (?, ?, ?)">>,
        [AccountId, AccountName, binary:copy(<<"x">>, 60)]),
    ok = slg_store_api:query(<<"INSERT INTO players "
        "(id, account_id, world_id, player_name, player_name_normalized) "
        "VALUES (?, ?, 1, ?, ?)">>, [PlayerId, AccountId, PlayerName, PlayerName]),
    ok = slg_store_api:query(<<"INSERT INTO cities "
        "(id, player_id, world_id, city_name, x, y) VALUES (?, ?, 1, 'city', ?, ?)">>,
        [CityId, PlayerId, CityX, CityY]),
    lists:foreach(fun(Type) -> ok = slg_store_api:query(
        <<"INSERT INTO player_resources (player_id, resource_type, amount, capacity, "
            "rate_per_second, last_settled_at) VALUES (?, ?, 1000, 10000, 0, "
            "UTC_TIMESTAMP(6))">>, [PlayerId, Type]) end,
        [<<"wood">>, <<"stone">>, <<"iron">>, <<"food">>]),
    Target#{account_id := AccountId, player_id := PlayerId, city_id := CityId}.

cleanup_player(F) ->
    PlayerId = maps:get(player_id, F), AccountId = maps:get(account_id, F),
    _ = slg_store_api:query(<<"DELETE FROM outbox_events WHERE aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?) OR "
        "(aggregate_type = 'task' AND aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?))">>, [PlayerId, PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM tasks WHERE aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?)">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM processed_commands WHERE owner_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM world_buildings WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM player_resources WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM cities WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]), ok.

cleanup(F) ->
    PlayerId = maps:get(player_id, F), AccountId = maps:get(account_id, F),
    {WorldId, PX, PY} = maps:get(partition_id, F),
    _ = slg_store_api:query(<<"DELETE FROM outbox_events WHERE aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?) OR "
        "(aggregate_type = 'task' AND aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?))">>, [PlayerId, PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM tasks WHERE aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?)">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM processed_commands WHERE owner_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM world_buildings WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM partition_leases WHERE world_id = ? "
        "AND partition_x = ? AND partition_y = ?">>, [WorldId, PX, PY]),
    _ = slg_store_api:query(<<"DELETE FROM tiles WHERE world_id = 1 AND x = ? AND y = ?">>,
        [maps:get(x, F), maps:get(y, F)]),
    _ = slg_store_api:query(<<"DELETE FROM player_resources WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM cities WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]), ok.

command(F, Suffix) -> #{command_id => unique_id("world-command-" ++ Suffix),
    correlation_id => unique_id("world-correlation"), world_id => 1,
    x => maps:get(x, F), y => maps:get(y, F), building_type => <<"fort">>}.
plan() -> #{duration_seconds => 120, cost => #{<<"wood">> => 200, <<"stone">> => 200}}.
start(F, Command) -> slg_world_build_repository:start_fort(maps:get(player_id, F),
    maps:get(owner_id, F), 1, Command, now_seconds(), plan()).
now_seconds() -> erlang:system_time(second).

count(<<"world_buildings">>, F) -> slg_store_api:query(
    <<"SELECT COUNT(*) FROM world_buildings WHERE player_id = ?">>, [maps:get(player_id, F)]);
count(<<"tasks">>, F) -> slg_store_api:query(
    <<"SELECT COUNT(*) FROM tasks WHERE aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?)">>, [maps:get(player_id, F)]);
count(<<"outbox_events">>, F) -> slg_store_api:query(
    <<"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id IN "
        "(SELECT id FROM world_buildings WHERE player_id = ?)">>, [maps:get(player_id, F)]).

assert_targeted_outbox(F, Expected) ->
    PlayerId = maps:get(player_id, F),
    {ok, _, [[Expected, Expected]]} = slg_store_api:query(
        <<"SELECT COUNT(*), SUM(recipient_player_id = ?) FROM outbox_events "
            "WHERE aggregate_id IN (SELECT id FROM world_buildings WHERE player_id = ?) "
            "AND event_type IN ('tile.changed.v1', 'task.changed.v1')">>,
        [PlayerId, PlayerId]),
    ok.

make_due(TaskId, BuildingId) ->
    ok = slg_store_api:query(<<"UPDATE tasks SET deadline = TIMESTAMPADD(SECOND, -1, "
        "UTC_TIMESTAMP(6)) WHERE task_id = ?">>, [TaskId]),
    %% 显式触发 deadline 时同时前移开始时间，保持 migration 021 的时间顺序约束。
    slg_store_api:query(<<"UPDATE world_buildings SET "
        "started_at = TIMESTAMPADD(SECOND, -2, UTC_TIMESTAMP(6)), "
        "finish_at = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE id = ?">>,
        [BuildingId]).

expire({WorldId, PX, PY}) -> slg_store_api:query(
    <<"UPDATE partition_leases SET lease_until = TIMESTAMPADD(SECOND, -1, "
        "UTC_TIMESTAMP(6)) WHERE world_id = ? AND partition_x = ? AND partition_y = ?">>,
    [WorldId, PX, PY]).

ensure_world() -> slg_store_api:query(<<"INSERT INTO worlds (id, world_name, width, height) "
    "VALUES (1, 'stage11', 256, 256) ON DUPLICATE KEY UPDATE id = VALUES(id)">>, []).
storage_ready() -> maps:get(mysql_connections, slg_store_pool:health(), 0) > 0
    andalso maps:get(redis_connections, slg_store_pool:health(), 0) > 0.
start_world_delivery_support() ->
    [start_named(slg_world_command_io_sup, fun slg_world_command_io_sup:start_link/0),
        start_named(slg_world_partition_sup, fun slg_world_partition_sup:start_link/0),
        start_named(slg_world_build_task_handler,
            fun slg_world_build_task_handler:start_link/0)].
start_named(Name, Start) ->
    case whereis(Name) of
        undefined -> {ok, Pid} = Start(), unlink(Pid), {owned, Pid};
        Pid when is_pid(Pid) -> {shared, Pid}
    end.
stop_world_delivery_support(Started) ->
    lists:foreach(fun
        ({owned, Pid}) -> exit(Pid, shutdown);
        ({shared, _Pid}) -> ok
    end, lists:reverse(Started)),
    ok.
eventually(_Fun, Remaining) when Remaining =< 0 -> {error, timeout};
eventually(Fun, Remaining) -> case Fun() of true -> ok;
    false -> receive after 50 -> eventually(Fun, Remaining - 50) end end.
unique_id(Prefix) -> iolist_to_binary([Prefix, "-",
    integer_to_binary(erlang:unique_integer([positive, monotonic]))]).
drain_down(0) -> ok;
drain_down(N) -> receive {'DOWN', _, process, _, _} -> drain_down(N - 1) after 5000 -> error(down_timeout) end.
await_down(Pid, Ref) -> receive {'DOWN', Ref, process, Pid, normal} -> ok
    after 5000 -> error(down_timeout) end.
to_binary(V) when is_binary(V) -> V; to_binary(V) when is_list(V) -> unicode:characters_to_binary(V).
ensure_loaded(App) -> case application:load(App) of ok -> ok;
    {error, {already_loaded, App}} -> ok end.
workspace_root() -> find_workspace_root(filename:dirname(code:which(?MODULE))).
find_workspace_root(Dir) -> case filelib:is_regular(filename:join(Dir, "rebar.config")) of
    true -> Dir; false -> find_workspace_root(filename:dirname(Dir)) end.
