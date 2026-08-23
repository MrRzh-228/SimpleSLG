-module(slg_world_march_real_SUITE).

%% 真实依赖 suite 复用单一隔离 schema；Docker/数据库只由阶段门禁启动一次。
-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([march_migrations/1, single_partition_replay/1,
    cross_partition_exactly_once/1, old_epoch_and_task_replay/1,
    claim_expiry_source_takeover_recovery/1, status_query_is_player_scoped/1,
    stale_origin_is_not_reported_as_busy_troop/1,
    completed_troop_can_march_again/1]).

all() -> [march_migrations, single_partition_replay,
    cross_partition_exactly_once, old_epoch_and_task_replay,
    claim_expiry_source_takeover_recovery, status_query_is_player_scoped,
    stale_origin_is_not_reported_as_busy_troop,
    completed_troop_can_march_again].

init_per_suite(Config) ->
    case {os:getenv("SLG_REAL_DB_TESTS"), os:getenv("SLG_STAGE12_SCHEMA"),
            os:getenv("SLG_MYSQL_DATABASE")} of
        {"true", Schema, Schema} when Schema =/= false ->
            Root = workspace_root(),
            ok = ensure_loaded(slg_core), ok = ensure_loaded(slg_store),
            ok = application:set_env(slg_core, game_config_file,
                filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])),
            ok = application:set_env(slg_store, migration_directory,
                filename:join([Root, "apps", "slg_store", "priv", "migrations"])),
            ok = application:set_env(slg_store, task_index_key,
                unicode:characters_to_binary("slg:stage12:" ++ Schema ++ ":tasks")),
            {ok, _} = application:ensure_all_started(slg_store),
            ok = eventually(fun storage_ready/0, 10000),
            ok = ensure_stage12_baseline(),
            {ok, [22, 23, 24, 25, 26, 27, 28] = Applied} = slg_store_api:migrate(),
            ok = ensure_world(), [{applied_stage12_migrations, Applied} | Config];
        {"true", _, _} -> {skip, "set identical SLG_STAGE12_SCHEMA and SLG_MYSQL_DATABASE"};
        _ -> {skip, "set SLG_REAL_DB_TESTS=true and isolated stage12 schema"}
    end.

end_per_suite(_Config) -> _ = application:stop(slg_store), ok.

march_migrations(Config) ->
    [22, 23, 24, 25, 26, 27, 28] =
        proplists:get_value(applied_stage12_migrations, Config),
    {ok, _, [[22], [23], [24], [25], [26], [27], [28]]} = slg_store_api:query(
        <<"SELECT version FROM schema_migrations WHERE version >= 22 ORDER BY version">>, []),
    {ok, _, [[30]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() "
            "AND table_name = 'marches'">>, []),
    {ok, _, [[15]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() "
            "AND table_name = 'troops'">>, []),
    %% player FK 需要一个 MySQL 自动辅助索引；其余两个 FK 已被显式业务索引覆盖。
    {ok, _, [[7]]} = slg_store_api:query(
        <<"SELECT COUNT(DISTINCT index_name) FROM information_schema.statistics "
            "WHERE table_schema = DATABASE() AND table_name = 'marches'">>, []),
    {ok, _, [[3, 4]]} = slg_store_api:query(
        <<"SELECT "
            "SUM(table_name = 'marches' AND constraint_type = 'FOREIGN KEY'), "
            "SUM(table_name = 'troops' AND constraint_type = 'FOREIGN KEY') "
            "FROM information_schema.table_constraints WHERE constraint_schema = DATABASE() "
            "AND table_name IN ('marches', 'troops')">>, []),
    {ok, _, [[0, <<"command_id">>]]} = slg_store_api:query(
        <<"SELECT non_unique, column_name FROM information_schema.statistics "
            "WHERE table_schema = DATABASE() AND table_name = 'marches' "
            "AND index_name = 'uk_marches_command'">>, []),
    {ok, _, [[<<"NO">>]]} = slg_store_api:query(
        <<"SELECT is_nullable FROM information_schema.columns WHERE table_schema = DATABASE() "
            "AND table_name = 'troops' AND column_name = 'world_id'">>, []), ok.

ensure_stage12_baseline() ->
    case slg_store_api:query(<<"SELECT version FROM schema_migrations ORDER BY version">>, []) of
        {ok, _Columns, Rows} ->
            Versions = [Version || [Version] <- Rows],
            case {slg_store_migrator:validate_baseline_versions(Versions, 21),
                    slg_store_migrator:schema_status()} of
                {ok, pending} -> ok;
                {{error, Reason}, _Status} -> ct:fail(Reason);
                {ok, Status} -> ct:fail({untrusted_stage12_baseline_checksums, Status})
            end;
        {error, Reason} -> ct:fail({stage12_baseline_unavailable, Reason});
        Other -> ct:fail({invalid_stage12_baseline_query, Other})
    end.

single_partition_replay(_Config) ->
    F = fixture("same", 2, 2, 3, 2),
    try
        Command = command(F, "command"), Plan = plan(F),
        {ok, First} = start(F, Command, Plan),
        true = maps:get(started_at, First) > 1,
        true = maps:get(arrive_at, First) =:= maps:get(started_at, First) + 1,
        {ok, First} = start(F, Command, Plan),
        {ok, _, [[1]]} = count(<<"marches">>, F),
        {ok, _, [[1]]} = count(<<"tasks">>, F),
        assert_outbox_count(maps:get(march_id, First), 2),
        complete(F, First),
        assert_completed(F),
        assert_outbox_count(maps:get(march_id, First), 5)
    after cleanup(F) end.

cross_partition_exactly_once(_Config) ->
    F = fixture("cross", 31, 2, 32, 2),
    try
        {ok, Started} = start(F, command(F, "command"), plan(F)),
        complete(F, Started),
        #{arrival_task_id := ArrivalTaskId, march_id := MarchId} = Started,
        {ok, #{outcome := already_arrived}} = slg_world_march_repository:arrive_march(
            ArrivalTaskId, maps:get(arrival_scheduler, F), maps:get(target_owner, F), 1,
            MarchId),
        {ok, _, [[1]]} = count(<<"marches">>, F),
        assert_completed(F)
    after cleanup(F) end.

old_epoch_and_task_replay(_Config) ->
    F = fixture("takeover", 31, 4, 32, 4),
    try
        {ok, Started = #{arrival_task_id := TaskId, march_id := MarchId}} =
            start(F, command(F, "command"), plan(F)),
        ok = make_arrival_due(TaskId, MarchId),
        Scheduler = maps:get(arrival_scheduler, F),
        {ok, _} = slg_store_api:claim_task(TaskId, Scheduler, 30),
        TargetPartition = maps:get(target_partition, F),
        OldOwner = maps:get(target_owner, F), ok = expire(TargetPartition),
        NewOwner = unique_id("new-target"),
        {ok, #{epoch := 2}} = slg_store_api:acquire_partition_lease(
            TargetPartition, NewOwner, 30),
        {error, #{class := not_owner}} = slg_world_march_repository:arrive_march(
            TaskId, Scheduler, OldOwner, 1, MarchId),
        {ok, _, [[<<"marching">>, <<"running">>]]} = slg_store_api:query(
            <<"SELECT m.state, t.status FROM marches m JOIN tasks t "
                "ON t.task_id = m.arrival_task_id WHERE m.id = ?">>, [MarchId]),
        {ok, Arrival} = slg_world_march_repository:arrive_march(
            TaskId, Scheduler, NewOwner, 2, MarchId),
        complete_confirm(F#{target_owner := NewOwner}, Started, Arrival),
        assert_completed(F)
    after cleanup(F) end.

claim_expiry_source_takeover_recovery(_Config) ->
    F = fixture("claim-recovery", 31, 6, 32, 6),
    try
        {ok, #{arrival_task_id := TaskId, march_id := MarchId}} =
            start(F, command(F, "command"), plan(F)),
        ok = make_arrival_due(TaskId, MarchId),
        FirstScheduler = unique_id("attempt-cycle"),
        {ok, _} = slg_store_api:claim_task(TaskId, FirstScheduler, 30),
        %% 普通 owner/基础设施瞬态错误即使到达 max_attempts，也 fenced 重开周期而不 failed。
        ok = slg_store_api:query(<<"UPDATE tasks SET attempts = max_attempts WHERE task_id = ?">>,
            [TaskId]),
        {ok, pending} = slg_store_api:retry_task(TaskId, FirstScheduler,
            #{class => not_owner, code => partition_not_owner, retryable => true}),
        {ok, _, [[<<"pending">>, 0]]} = slg_store_api:query(
            <<"SELECT status, attempts FROM tasks WHERE task_id = ?">>, [TaskId]),

        ok = make_task_due(TaskId),
        InterruptedScheduler = unique_id("interrupted-scheduler"),
        {ok, _} = slg_store_api:claim_task(TaskId, InterruptedScheduler, 30),
        %% 模拟 admission ACK 后 worker 中断：claim 留在 running，过期恢复后仍使用原 task_id。
        ok = expire_task_claim(TaskId),
        {error, #{class := not_owner}} = slg_world_march_repository:arrive_march(
            TaskId, InterruptedScheduler, maps:get(target_owner, F), 1, MarchId),
        {ok, RecoveredArrival} = slg_store_api:recover_tasks(10),
        true = lists:member(TaskId, RecoveredArrival),
        ArrivalScheduler = unique_id("recovered-arrival"),
        {ok, _} = slg_store_api:claim_task(TaskId, ArrivalScheduler, 30),
        {ok, #{source_confirm_task_id := ConfirmTaskId}} =
            slg_world_march_repository:arrive_march(TaskId, ArrivalScheduler,
                maps:get(target_owner, F), 1, MarchId),

        InterruptedConfirm = unique_id("interrupted-confirm"),
        {ok, _} = slg_store_api:claim_task(ConfirmTaskId, InterruptedConfirm, 30),
        ok = expire_task_claim(ConfirmTaskId),
        {error, #{class := not_owner}} = slg_world_march_repository:confirm_source(
            ConfirmTaskId, InterruptedConfirm, maps:get(source_owner, F), 1, MarchId),
        {ok, RecoveredConfirm} = slg_store_api:recover_tasks(10),
        true = lists:member(ConfirmTaskId, RecoveredConfirm),
        ConfirmScheduler = unique_id("recovered-confirm"),
        {ok, _} = slg_store_api:claim_task(ConfirmTaskId, ConfirmScheduler, 30),

        SourcePartition = maps:get(source_partition, F),
        OldSourceOwner = maps:get(source_owner, F),
        ok = expire(SourcePartition),
        NewSourceOwner = unique_id("new-source-owner"),
        {ok, #{epoch := 2}} = slg_store_api:acquire_partition_lease(
            SourcePartition, NewSourceOwner, 30),
        {error, #{class := not_owner}} = slg_world_march_repository:confirm_source(
            ConfirmTaskId, ConfirmScheduler, OldSourceOwner, 1, MarchId),
        {ok, #{outcome := completed}} = slg_world_march_repository:confirm_source(
            ConfirmTaskId, ConfirmScheduler, NewSourceOwner, 2, MarchId),
        assert_completed(F),
        assert_outbox_count(MarchId, 5)
    after cleanup(F) end.

status_query_is_player_scoped(_Config) ->
    F = fixture("status-query", 31, 8, 32, 8),
    try
        {ok, Started = #{march_id := MarchId, arrival_task_id := TaskId}} =
            start(F, command(F, "command"), plan(F)),
        PlayerId = maps:get(player_id, F),
        {ok, Started} = slg_world_status_repository:march(PlayerId, MarchId),
        {ok, #{task_id := TaskId, aggregate_type := <<"march">>,
            aggregate_id := MarchId}} = slg_world_status_repository:task(PlayerId, TaskId),
        {error, #{class := forbidden, code := march_not_found}} =
            slg_world_status_repository:march(PlayerId + 1000000, MarchId),
        {error, #{class := forbidden, code := world_task_not_found}} =
            slg_world_status_repository:task(PlayerId + 1000000, TaskId)
    after cleanup(F) end.

stale_origin_is_not_reported_as_busy_troop(_Config) ->
    F = fixture("stale-origin", 2, 10, 3, 10),
    try
        StaleCommand = (command(F, "stale-origin"))#{start_x := 1},
        {error, #{class := conflict, code := troop_origin_mismatch,
            retryable := false}} = start(F, StaleCommand, plan(F)),
        {ok, _, [[0]]} = count(<<"marches">>, F),
        {ok, _, [[<<"idle">>, null]]} = slg_store_api:query(
            <<"SELECT state, active_march_id FROM troops WHERE id = ?">>,
            [maps:get(troop_id, F)])
    after cleanup(F) end.

completed_troop_can_march_again(_Config) ->
    F = fixture("consecutive", 31, 12, 32, 12),
    try
        {ok, First} = start(F, command(F, "outbound"), plan(F)),
        complete(F, First),
        ReverseF = F#{sx := maps:get(tx, F), sy := maps:get(ty, F),
            tx := maps:get(sx, F), ty := maps:get(sy, F),
            source_partition := maps:get(target_partition, F),
            target_partition := maps:get(source_partition, F),
            source_owner := maps:get(target_owner, F),
            target_owner := maps:get(source_owner, F)},
        {ok, Second} = start(ReverseF, command(ReverseF, "return"), plan(ReverseF)),
        complete(ReverseF, Second),
        assert_completed(ReverseF),
        {ok, _, [[2]]} = count(<<"marches">>, F),
        {ok, _, [[4]]} = count(<<"tasks">>, F)
    after cleanup(F) end.

fixture(Prefix, SX, SY, TX, TY) ->
    Base = 2000000000000 + erlang:unique_integer([positive, monotonic]) * 10,
    AccountId = Base, PlayerId = Base + 1, CityId = Base + 2, TroopId = Base + 3,
    Name = unique_id(Prefix),
    ok = slg_store_api:query(<<"INSERT INTO accounts (id, account_name, password_hash) "
        "VALUES (?, ?, ?)">>, [AccountId, Name, binary:copy(<<"x">>, 60)]),
    ok = slg_store_api:query(<<"INSERT INTO players (id, account_id, world_id, player_name, "
        "player_name_normalized) VALUES (?, ?, 1, ?, ?)">>,
        [PlayerId, AccountId, Name, Name]),
    ok = slg_store_api:query(<<"INSERT INTO cities (id, player_id, world_id, city_name, x, y) "
        "VALUES (?, ?, 1, 'city', ?, ?)">>, [CityId, PlayerId, SX, SY]),
    {1, SPX, SPY} = partition(SX, SY), {1, TPX, TPY} = partition(TX, TY),
    ok = slg_store_api:query(<<"INSERT INTO troops (id, player_id, city_id, world_id, x, y, "
        "partition_x, partition_y, state, unit_count) VALUES (?, ?, ?, 1, ?, ?, ?, ?, "
        "'idle', 100)">>, [TroopId, PlayerId, CityId, SX, SY, SPX, SPY]),
    insert_tile(SX, SY, SPX, SPY),
    case {SX, SY} =:= {TX, TY} of true -> ok; false -> insert_tile(TX, TY, TPX, TPY) end,
    SourceOwner = unique_id("source-owner"),
    {ok, #{epoch := 1}} = slg_store_api:acquire_partition_lease(
        {1, SPX, SPY}, SourceOwner, 30),
    TargetOwner = case {SPX, SPY} =:= {TPX, TPY} of
        true -> SourceOwner;
        false -> Owner = unique_id("target-owner"),
            {ok, #{epoch := 1}} = slg_store_api:acquire_partition_lease(
                {1, TPX, TPY}, Owner, 30), Owner
    end,
    #{account_id => AccountId, player_id => PlayerId, city_id => CityId,
        troop_id => TroopId, sx => SX, sy => SY, tx => TX, ty => TY,
        source_partition => {1, SPX, SPY}, target_partition => {1, TPX, TPY},
        source_owner => SourceOwner, target_owner => TargetOwner,
        arrival_scheduler => unique_id("arrival-scheduler"),
        confirm_scheduler => unique_id("confirm-scheduler")}.

insert_tile(X, Y, PX, PY) -> slg_store_api:query(
    <<"INSERT INTO tiles (world_id, x, y, partition_x, partition_y, terrain_type, passable, "
        "move_cost) VALUES (1, ?, ?, ?, ?, 'plain', TRUE, 1)">>, [X, Y, PX, PY]).

command(F, Suffix) -> #{command_id => unique_id("march-" ++ Suffix),
    correlation_id => unique_id("correlation"), troop_id => maps:get(troop_id, F),
    world_id => 1, start_x => maps:get(sx, F), start_y => maps:get(sy, F),
    target_x => maps:get(tx, F), target_y => maps:get(ty, F)}.
plan(F) -> #{path => [{maps:get(sx, F), maps:get(sy, F)},
        {maps:get(tx, F), maps:get(ty, F)}], total_cost => 1, searched_nodes => 2,
    duration_seconds => 1, config_version => <<"test-v1">>}.
start(F, Command, Plan) -> slg_world_march_repository:start_march(maps:get(player_id, F),
    maps:get(source_owner, F), 1, Command, 1, Plan).

complete(F, Started = #{arrival_task_id := TaskId, march_id := MarchId}) ->
    ok = make_arrival_due(TaskId, MarchId), Scheduler = maps:get(arrival_scheduler, F),
    {ok, _} = slg_store_api:claim_task(TaskId, Scheduler, 30),
    {ok, Arrival} = slg_world_march_repository:arrive_march(TaskId, Scheduler,
        maps:get(target_owner, F), 1, MarchId),
    complete_confirm(F, Started, Arrival).

complete_confirm(F, #{march_id := MarchId}, #{source_confirm_task_id := ConfirmTaskId}) ->
    ConfirmScheduler = maps:get(confirm_scheduler, F),
    {ok, _} = slg_store_api:claim_task(ConfirmTaskId, ConfirmScheduler, 30),
    {ok, #{outcome := completed}} = slg_world_march_repository:confirm_source(
        ConfirmTaskId, ConfirmScheduler, maps:get(source_owner, F), 1, MarchId),
    {ok, #{outcome := already_completed}} = slg_world_march_repository:confirm_source(
        ConfirmTaskId, ConfirmScheduler, maps:get(source_owner, F), 1, MarchId), ok.

make_arrival_due(TaskId, MarchId) ->
    ok = slg_store_api:query(<<"UPDATE tasks SET deadline = TIMESTAMPADD(SECOND, -1, "
        "UTC_TIMESTAMP(6)) WHERE task_id = ?">>, [TaskId]),
    slg_store_api:query(<<"UPDATE marches SET started_at = TIMESTAMPADD(SECOND, -2, "
        "UTC_TIMESTAMP(6)), arrive_at = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) "
        "WHERE id = ?">>, [MarchId]).

make_task_due(TaskId) -> slg_store_api:query(
    <<"UPDATE tasks SET deadline = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) "
        "WHERE task_id = ?">>, [TaskId]).

expire_task_claim(TaskId) -> slg_store_api:query(
    <<"UPDATE tasks SET claim_until = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) "
        "WHERE task_id = ? AND status = 'running'">>, [TaskId]).

assert_completed(F) ->
    {ok, _, [[<<"idle">>, 1, X, Y, null]]} = slg_store_api:query(
        <<"SELECT state, world_id, x, y, active_march_id FROM troops WHERE id = ?">>,
        [maps:get(troop_id, F)]),
    X = maps:get(tx, F), Y = maps:get(ty, F),
    {ok, _, [[<<"completed">>, 2]]} = slg_store_api:query(
        <<"SELECT state, (SELECT COUNT(*) FROM tasks WHERE aggregate_type = 'march' "
            "AND aggregate_id = m.id AND status = 'succeeded') FROM marches m WHERE id = "
            "(SELECT active_march_id FROM troops WHERE id = ?) OR m.troop_id = ? LIMIT 1">>,
        [maps:get(troop_id, F), maps:get(troop_id, F)]), ok.

assert_outbox_count(MarchId, Expected) ->
    {ok, _, [[Expected, Expected, Expected]]} = slg_store_api:query(
        <<"SELECT COUNT(*), COUNT(DISTINCT event_id), "
            "SUM(recipient_player_id = (SELECT player_id FROM marches WHERE id = ?)) "
            "FROM outbox_events "
            "WHERE aggregate_id = ? AND event_type IN ('march.started.v1', "
            "'march.arrived.v1', 'march.completed.v1', 'task.changed.v1')">>,
        [MarchId, MarchId]), ok.

count(<<"marches">>, F) -> slg_store_api:query(
    <<"SELECT COUNT(*) FROM marches WHERE troop_id = ?">>, [maps:get(troop_id, F)]);
count(<<"tasks">>, F) -> slg_store_api:query(
    <<"SELECT COUNT(*) FROM tasks WHERE aggregate_type = 'march' AND aggregate_id IN "
        "(SELECT id FROM marches WHERE troop_id = ?)">>, [maps:get(troop_id, F)]).

cleanup(F) ->
    TroopId = maps:get(troop_id, F), PlayerId = maps:get(player_id, F),
    _ = slg_store_api:query(<<"DELETE FROM outbox_events WHERE aggregate_id IN "
        "(SELECT id FROM marches WHERE troop_id = ?)">>, [TroopId]),
    _ = slg_store_api:query(<<"DELETE FROM tasks WHERE aggregate_type = 'march' AND "
        "aggregate_id IN (SELECT id FROM marches WHERE troop_id = ?)">>, [TroopId]),
    _ = slg_store_api:query(<<"UPDATE troops SET active_march_id = NULL WHERE id = ?">>, [TroopId]),
    _ = slg_store_api:query(<<"DELETE FROM processed_commands WHERE owner_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM marches WHERE troop_id = ?">>, [TroopId]),
    _ = slg_store_api:query(<<"DELETE FROM troops WHERE id = ?">>, [TroopId]),
    lists:foreach(fun({1, PX, PY}) -> _ = slg_store_api:query(
        <<"DELETE FROM partition_leases WHERE world_id = 1 AND partition_x = ? "
            "AND partition_y = ?">>, [PX, PY]) end,
        lists:usort([maps:get(source_partition, F), maps:get(target_partition, F)])),
    lists:foreach(fun({X, Y}) -> _ = slg_store_api:query(
        <<"DELETE FROM tiles WHERE world_id = 1 AND x = ? AND y = ?">>, [X, Y]) end,
        lists:usort([{maps:get(sx, F), maps:get(sy, F)}, {maps:get(tx, F), maps:get(ty, F)}])),
    _ = slg_store_api:query(<<"DELETE FROM cities WHERE id = ?">>, [maps:get(city_id, F)]),
    _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [maps:get(account_id, F)]), ok.

partition(X, Y) -> {1, X div 32, Y div 32}.
expire({WorldId, PX, PY}) -> slg_store_api:query(
    <<"UPDATE partition_leases SET lease_until = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) "
        "WHERE world_id = ? AND partition_x = ? AND partition_y = ?">>, [WorldId, PX, PY]).
ensure_world() -> slg_store_api:query(<<"INSERT INTO worlds (id, world_name, width, height) "
    "VALUES (1, 'stage12', 256, 256) ON DUPLICATE KEY UPDATE id = VALUES(id)">>, []).
storage_ready() -> maps:get(mysql_connections, slg_store_pool:health(), 0) > 0
    andalso maps:get(redis_connections, slg_store_pool:health(), 0) > 0.
eventually(_Fun, Remaining) when Remaining =< 0 -> {error, timeout};
eventually(Fun, Remaining) -> case Fun() of true -> ok;
    false -> receive after 50 -> eventually(Fun, Remaining - 50) end end.
unique_id(Prefix) -> iolist_to_binary([Prefix, "-",
    integer_to_binary(erlang:unique_integer([positive, monotonic]))]).
ensure_loaded(App) -> case application:load(App) of ok -> ok;
    {error, {already_loaded, App}} -> ok end.
workspace_root() -> find_workspace_root(filename:dirname(code:which(?MODULE))).
find_workspace_root(Dir) -> case filelib:is_regular(filename:join(Dir, "rebar.config")) of
    true -> Dir; false -> find_workspace_root(filename:dirname(Dir)) end.
