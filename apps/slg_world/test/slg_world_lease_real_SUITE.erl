-module(slg_world_lease_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([partition_lease_migration/1, concurrent_acquire_single_winner/1,
    partition_lease_interrupted_version_recovery/1,
    partition_lease_drift_is_not_recorded/1,
    expired_takeover_fences_old_owner/1, dual_peer_single_owner/1]).

-spec all() -> [atom()].
all() -> [partition_lease_migration, partition_lease_interrupted_version_recovery,
    partition_lease_drift_is_not_recorded, concurrent_acquire_single_winner,
    expired_takeover_fences_old_owner, dual_peer_single_owner].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case {os:getenv("SLG_REAL_DB_TESTS"), os:getenv("SLG_STAGE10_SCHEMA"),
            os:getenv("SLG_MYSQL_DATABASE")} of
        {"true", Schema, Schema} when Schema =/= false ->
            Root = workspace_root(),
            ok = ensure_loaded(slg_core),
            ok = ensure_loaded(slg_store),
            ok = application:set_env(slg_core, game_config_file,
                filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])),
            ok = application:set_env(slg_store, migration_directory,
                filename:join([Root, "apps", "slg_store", "priv", "migrations"])),
            Namespace = unicode:characters_to_binary("slg:stage10:" ++ Schema),
            ok = application:set_env(slg_store, partition_route_namespace, Namespace),
            {ok, _} = application:ensure_all_started(slg_store),
            ok = eventually(fun storage_ready/0, 10000),
            {ok, _Applied} = slg_store_api:migrate(),
            [{workspace_root, Root}, {route_namespace, Namespace} | Config];
        {"true", _, _} ->
            {skip, "set identical SLG_STAGE10_SCHEMA and SLG_MYSQL_DATABASE for isolation"};
        _ -> {skip, "set SLG_REAL_DB_TESTS=true and an isolated stage10 schema"}
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) -> _ = application:stop(slg_store), ok.

-spec partition_lease_migration(list()) -> ok.
partition_lease_migration(_Config) ->
    {ok, _Columns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 20">>, []),
    {ok, _PkColumns, [[PrimaryKey]]} = slg_store_api:query(
        <<"SELECT GROUP_CONCAT(column_name ORDER BY ordinal_position SEPARATOR ',') "
            "FROM information_schema.key_column_usage WHERE table_schema = DATABASE() "
            "AND table_name = 'partition_leases' AND constraint_name = 'PRIMARY'">>, []),
    <<"world_id,partition_x,partition_y">> = to_binary(PrimaryKey),
    ok.

%% 模拟 DDL 已提交、schema_migrations 尚未写入时进程中断；重跑必须按完整 effect
%% contract 补记版本，而不是重新解释局部 duplicate 错误。
-spec partition_lease_interrupted_version_recovery(list()) -> ok.
partition_lease_interrupted_version_recovery(_Config) ->
    ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 20">>, []),
    {ok, Applied} = slg_store_api:migrate(),
    true = lists:member(20, Applied),
    {ok, _Columns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 20">>, []),
    ok.

%% 同名错误表不能因 CREATE TABLE IF NOT EXISTS 成功而补记版本。case 在 finally 中恢复
%% 完整 migration，避免污染同一阶段复用的隔离 schema。
-spec partition_lease_drift_is_not_recorded(list()) -> ok.
partition_lease_drift_is_not_recorded(_Config) ->
    ok = slg_store_api:query(<<"DELETE FROM schema_migrations WHERE version = 20">>, []),
    ok = slg_store_api:query(<<"DROP TABLE partition_leases">>, []),
    ok = slg_store_api:query(<<"CREATE TABLE partition_leases ("
        "world_id BIGINT UNSIGNED NOT NULL PRIMARY KEY, "
        "owner_instance_id VARBINARY(128) NOT NULL) ENGINE=InnoDB">>, []),
    try
        {error, {migration_failed, 20, migration_effect_mismatch}} = slg_store_api:migrate(),
        {ok, _Columns, [[0]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM schema_migrations WHERE version = 20">>, [])
    after
        ok = slg_store_api:query(<<"DROP TABLE partition_leases">>, []),
        {ok, Applied} = slg_store_api:migrate(),
        true = lists:member(20, Applied)
    end,
    ok.

-spec concurrent_acquire_single_winner(list()) -> ok.
concurrent_acquire_single_winner(_Config) ->
    with_partition(fun(PartitionId) ->
        Parent = self(),
        OwnerA = unique_id("owner-a"), OwnerB = unique_id("owner-b"),
        Pids = [spawn_monitor(fun() -> receive go -> ok end,
            Parent ! {lease_result, Owner,
                slg_store_api:acquire_partition_lease(PartitionId, Owner, 30)}
        end) || Owner <- [OwnerA, OwnerB]],
        lists:foreach(fun({Pid, _}) -> Pid ! go end, Pids),
        Results = receive_results(2, []),
        1 = length([ok || {_Owner, {ok, _}} <- Results]),
        1 = length([ok || {_Owner, {error, #{class := not_owner}}} <- Results]),
        {ok, _Columns, [[1]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM partition_leases WHERE world_id = ? "
                "AND partition_x = ? AND partition_y = ? AND epoch = 1">>,
            tuple_to_list(PartitionId)),
        drain_down(2)
    end).

-spec expired_takeover_fences_old_owner(list()) -> ok.
expired_takeover_fences_old_owner(_Config) ->
    with_partition(fun(PartitionId) ->
        OwnerA = unique_id("old-owner"), OwnerB = unique_id("new-owner"),
        {ok, #{epoch := 1}} = slg_store_api:acquire_partition_lease(PartitionId, OwnerA, 30),
        ok = expire(PartitionId),
        {ok, #{epoch := 2}} = slg_store_api:acquire_partition_lease(PartitionId, OwnerB, 30),
        {error, #{class := not_owner}} =
            slg_store_api:renew_partition_lease(PartitionId, OwnerA, 1, 30),
        {error, #{class := not_owner}} =
            slg_store_api:partition_write_fence(PartitionId, OwnerA, 1),
        {ok, 2} = slg_store_api:partition_write_fence(PartitionId, OwnerB, 2)
    end).

%% 两个受控 peer 使用同一隔离 schema、不同 owner incarnation 并发争抢同一三元 ID；
%% 断言 facade 结果与 MySQL 权威行一致，不依赖 pg/Redis 或远端 PID。
-spec dual_peer_single_owner(list()) -> ok.
dual_peer_single_owner(Config) ->
    PartitionId = {1, 0, 0},
    ok = ensure_default_world(),
    ok = slg_store_api:query(<<"DELETE FROM partition_leases WHERE world_id = 1">>, []),
    {ok, PeerA, _NodeA} = start_world_peer(stage10_a, Config),
    {ok, PeerB, _NodeB} = start_world_peer(stage10_b, Config),
    try
        ok = eventually(fun() -> exactly_one_write_owner([PeerA, PeerB], PartitionId) end,
            15000),
        [{WinnerPeer, Winner}, {LoserPeer, _Loser}] = order_peer_ownership(
            PeerA, PeerB, PartitionId),
        #{owner_id := OldOwner, epoch := OldEpoch, ownership := write_owner} = Winner,
        ok = peer:stop(WinnerPeer),
        ok = expire(PartitionId),
        ok = eventually(fun() ->
            case peer_ownership(LoserPeer, PartitionId) of
                {ok, #{ownership := write_owner, epoch := Epoch}} when Epoch > OldEpoch -> true;
                _ -> false
            end
        end, 10000),
        {ok, #{owner_id := NewOwner, epoch := NewEpoch}} =
            peer_ownership(LoserPeer, PartitionId),
        true = NewOwner =/= OldOwner,
        true = NewEpoch > OldEpoch,
        {error, #{class := not_owner}} =
            slg_store_api:partition_write_fence(PartitionId, OldOwner, OldEpoch),
        {ok, NewEpoch} = slg_store_api:partition_write_fence(PartitionId, NewOwner, NewEpoch),
        ok = peer:stop(LoserPeer)
    after
        safe_stop_peer(PeerA), safe_stop_peer(PeerB),
        ok = slg_store_api:query(<<"DELETE FROM partition_leases WHERE world_id = 1">>, [])
    end.

-spec start_store_peer(atom(), list()) -> {ok, pid(), node()}.
start_store_peer(Prefix, Config) ->
    Name = list_to_atom(atom_to_list(Prefix) ++ "_" ++
        integer_to_list(erlang:unique_integer([positive]))),
    {ok, Peer, Node} = peer:start_link(#{name => Name, connection => standard_io}),
    ok = peer:call(Peer, code, add_paths, [code:get_path()]),
    Root = proplists:get_value(workspace_root, Config),
    ok = peer:call(Peer, application, set_env, [slg_core, game_config_file,
        filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])]),
    ok = peer:call(Peer, application, set_env, [slg_store, migration_directory,
        filename:join([Root, "apps", "slg_store", "priv", "migrations"])]),
    ok = peer:call(Peer, application, set_env, [slg_store, partition_route_namespace,
        proplists:get_value(route_namespace, Config)]),
    {ok, _} = peer:call(Peer, application, ensure_all_started, [slg_store]),
    ok = eventually(fun() ->
        Health = peer:call(Peer, slg_store_pool, health, []),
        maps:get(mysql_connections, Health, 0) > 0
    end, 10000),
    {ok, Peer, Node}.

-spec start_world_peer(atom(), list()) -> {ok, pid(), node()}.
start_world_peer(Prefix, Config) ->
    {ok, Peer, Node} = start_store_peer(Prefix, Config),
    %% 未 load 的 application 在 ensure_all_started 时会用 .app 默认 env 覆盖提前写入值。
    %% 先显式 load，再设置测试配置，保证 peer 走 generated bootstrap 和短 retry。
    ok = peer:call(Peer, application, load, [slg_world]),
    ok = peer:call(Peer, application, set_env, [slg_world, bootstrap_mode, generated]),
    ok = peer:call(Peer, application, set_env, [slg_world, lease_duration_seconds, 30]),
    ok = peer:call(Peer, application, set_env, [slg_world, lease_renew_interval_ms, 5000]),
    ok = peer:call(Peer, application, set_env, [slg_world, lease_retry_ms, 100]),
    ok = peer:call(Peer, application, set_env, [slg_world, lease_tick_ms, 50]),
    {ok, _} = peer:call(Peer, application, ensure_all_started, [slg_world]),
    ok = eventually(fun() ->
        case peer:call(Peer, slg_world_api, health, []) of
            #{bootstrap := #{status := ready}} -> true;
            _ -> false
        end
    end, 15000),
    {ok, Peer, Node}.

-spec ensure_default_world() -> ok.
ensure_default_world() ->
    slg_store_api:query(<<"INSERT IGNORE INTO worlds (id, world_name, width, height) "
        "VALUES (1, 'stage10-default-world', 256, 256)">>, []).

-spec peer_ownership(pid(), slg_world_map:partition_id()) -> {ok, map()} | {error, term()}.
peer_ownership(Peer, PartitionId) ->
    peer:call(Peer, slg_world_api, partition_ownership, [PartitionId]).

-spec exactly_one_write_owner([pid()], slg_world_map:partition_id()) -> boolean().
exactly_one_write_owner(Peers, PartitionId) ->
    1 =:= length([ok || Peer <- Peers,
        {ok, #{ownership := write_owner}} <- [peer_ownership(Peer, PartitionId)]]).

-spec order_peer_ownership(pid(), pid(), slg_world_map:partition_id()) ->
    [{pid(), map()}].
order_peer_ownership(PeerA, PeerB, PartitionId) ->
    Items = [{PeerA, element(2, peer_ownership(PeerA, PartitionId))},
        {PeerB, element(2, peer_ownership(PeerB, PartitionId))}],
    lists:sort(fun({_Peer1, #{ownership := Ownership1}},
            {_Peer2, #{ownership := Ownership2}}) ->
        Ownership1 =:= write_owner andalso Ownership2 =/= write_owner
    end, Items).

-spec safe_stop_peer(pid()) -> ok.
safe_stop_peer(Peer) ->
    try peer:stop(Peer) of _ -> ok catch _:_ -> ok end.

-spec with_partition(fun((slg_world_map:partition_id()) -> ok)) -> ok.
with_partition(Fun) ->
    WorldId = erlang:unique_integer([positive]) + 1000000,
    PartitionId = {WorldId, 0, 0},
    ok = slg_store_api:query(
        <<"INSERT INTO worlds (id, world_name, width, height) VALUES (?, ?, 32, 32)">>,
        [WorldId, unique_id("world")]),
    try Fun(PartitionId)
    after
        ok = slg_store_api:query(
            <<"DELETE FROM partition_leases WHERE world_id = ?">>, [WorldId]),
        ok = slg_store_api:query(<<"DELETE FROM worlds WHERE id = ?">>, [WorldId])
    end.

-spec expire(slg_world_map:partition_id()) -> ok.
expire({WorldId, PX, PY}) -> slg_store_api:query(
    <<"UPDATE partition_leases SET lease_until = TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) "
        "WHERE world_id = ? AND partition_x = ? AND partition_y = ?">>, [WorldId, PX, PY]).

-spec receive_results(non_neg_integer(), list()) -> list().
receive_results(0, Acc) -> Acc;
receive_results(Count, Acc) -> receive
    {lease_result, Owner, Result} -> receive_results(Count - 1, [{Owner, Result} | Acc])
after 10000 -> ct:fail(partition_acquire_timeout)
end.

-spec drain_down(non_neg_integer()) -> ok.
drain_down(0) -> ok;
drain_down(Count) -> receive
    {'DOWN', _Monitor, process, _Pid, _Reason} -> drain_down(Count - 1)
after 1000 -> ct:fail(worker_down_timeout)
end.

-spec storage_ready() -> boolean().
storage_ready() ->
    Health = slg_store_pool:health(),
    maps:get(mysql_connections, Health, 0) > 0 andalso
        maps:get(redis_connections, Health, 0) > 0.

-spec eventually(fun(() -> boolean()), integer()) -> ok | {error, timeout}.
eventually(_Predicate, Remaining) when Remaining =< 0 -> {error, timeout};
eventually(Predicate, Remaining) ->
    case Predicate() of
        true -> ok;
        false -> receive after 50 -> ok end, eventually(Predicate, Remaining - 50)
    end.

-spec unique_id(string()) -> binary().
unique_id(Prefix) -> iolist_to_binary([Prefix, "-",
    integer_to_binary(erlang:unique_integer([positive, monotonic]))]).

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).

-spec ensure_loaded(atom()) -> ok.
ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

-spec workspace_root() -> file:filename_all().
workspace_root() -> find_workspace_root(filename:dirname(code:which(?MODULE))).
-spec find_workspace_root(file:filename_all()) -> file:filename_all().
find_workspace_root(Directory) ->
    case filelib:is_regular(filename:join(Directory, "rebar.config")) of
        true -> Directory;
        false -> find_workspace_root(filename:dirname(Directory))
    end.
