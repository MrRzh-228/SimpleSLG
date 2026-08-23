-module(slg_world_failure_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([fort_owner_node_crash_after_final_dml/1,
    march_worker_and_owner_node_failures/1, await_final_dml/5]).

-define(BARRIER_TIMEOUT_MS, 10000).
-define(EVENTUALLY_TIMEOUT_MS, 15000).

-spec all() -> [atom()].
all() -> [fort_owner_node_crash_after_final_dml,
    march_worker_and_owner_node_failures].

%% 本 suite 不创建、不迁移 schema。只有外部协调者显式授权的独立 v28 clone、
%% 具名根节点与非默认 cookie 同时满足时，才允许任何 fixture 写入。
-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case environment_guard() of
        {skip, _} = Skip -> Skip;
        {ok, Schema} -> init_authorized_suite(Schema, Config)
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(Config) ->
    case proplists:get_value(task_key, Config) of
        undefined -> ok;
        TaskKey -> _ = slg_store_api:redis([<<"DEL">>, TaskKey]), ok
    end,
    _ = application:stop(slg_store),
    _ = application:stop(slg_core),
    ok.

-spec environment_guard() -> {ok, string()} | {skip, string()}.
environment_guard() ->
    StageSchema = os:getenv("SLG_STAGE13_SCHEMA"),
    MysqlSchema = os:getenv("SLG_MYSQL_DATABASE"),
    case {os:getenv("SLG_REAL_DB_TESTS"), StageSchema, MysqlSchema,
            node(), erlang:get_cookie()} of
        {"true", Schema, Schema, Node, Cookie}
                when Schema =/= false, Node =/= nonode@nohost, Cookie =/= nocookie ->
            case default_schema(Schema) of
                true -> {skip, "SLG_STAGE13_SCHEMA must be an authorized non-default v28 clone"};
                false -> {ok, Schema}
            end;
        {"true", _, _, nonode@nohost, _} ->
            {skip, "run with --sname and --setcookie for the two-peer world failure suite"};
        {"true", _, _, _, nocookie} ->
            {skip, "run with a non-default --setcookie for the two-peer world failure suite"};
        {"true", _, _, _, _} ->
            {skip, "SLG_STAGE13_SCHEMA must exactly equal SLG_MYSQL_DATABASE"};
        _ ->
            {skip, "set SLG_REAL_DB_TESTS=true and authorize an isolated stage13 v28 clone"}
    end.

-spec init_authorized_suite(string(), list()) -> list() | {skip, string()}.
init_authorized_suite(Schema, Config) ->
    Root = workspace_root(),
    ok = ensure_loaded(slg_core),
    ok = ensure_loaded(slg_store),
    ok = application:set_env(slg_core, game_config_file,
        filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])),
    ok = application:set_env(slg_store, migration_directory,
        filename:join([Root, "apps", "slg_store", "priv", "migrations"])),
    Namespace = unicode:characters_to_binary(["slg:stage13:b:", Schema, ":",
        integer_to_list(erlang:unique_integer([positive, monotonic]))]),
    TaskKey = <<Namespace/binary, ":tasks">>,
    RouteNamespace = <<Namespace/binary, ":routes">>,
    ok = application:set_env(slg_store, task_index_key, TaskKey),
    ok = application:set_env(slg_store, partition_route_namespace, RouteNamespace),
    case application:ensure_all_started(slg_store) of
        {ok, _} ->
            case authorized_schema_ready() of
                ok -> [{workspace_root, Root}, {schema, Schema},
                    {task_key, TaskKey}, {route_namespace, RouteNamespace} | Config];
                {error, Reason} ->
                    _ = application:stop(slg_store),
                    {skip, lists:flatten(io_lib:format(
                        "authorized v28 schema preflight failed: ~p", [Reason]))}
            end;
        {error, Reason} ->
            {skip, lists:flatten(io_lib:format("store startup failed: ~p", [Reason]))}
    end.

-spec authorized_schema_ready() -> ok | {error, term()}.
authorized_schema_ready() ->
    case eventually(fun() ->
            case slg_store_api:health() of
                #{schema_status := ready} -> true;
                _ -> false
            end
        end, 10000) of
        ok ->
            case slg_store_api:query(
                    <<"SELECT COUNT(*), MIN(version), MAX(version), "
                        "COUNT(DISTINCT version) FROM schema_migrations">>, []) of
                {ok, _, [[28, 1, 28, 28]]} -> ok;
                Other -> {error, {schema_migrations_not_exactly_1_to_28, Other}}
            end;
        {error, timeout, Last} -> {error, {store_not_ready, Last}}
    end.

-spec fort_owner_node_crash_after_final_dml(list()) -> ok.
fort_owner_node_crash_after_final_dml(Config) ->
    with_world_peers(Config, fun(Peers) ->
        {Partition, OwnerPeer, StandbyPeer, OldOwnership} = fort_partition(Peers),
        OldOwner = maps:get(owner_id, OldOwnership),
        OldEpoch = maps:get(epoch, OldOwnership),
        Fixture = fort_fixture(Partition),
        try
            {ok, #{building := #{building_id := BuildingId, task_id := TaskId}}} =
                peer_call(OwnerPeer, slg_world_api, start_world_build,
                    [maps:get(player_id, Fixture), fort_command(Fixture)]),
            ok = make_fort_due(TaskId, BuildingId),
            OldScheduler = unique_id("fort-old-scheduler"),
            {ok, _} = slg_store_api:claim_task(TaskId, OldScheduler, 30),
            BarrierId = unique_id("fort-after"),
            ok = enable_barrier(OwnerPeer, BarrierId),
            {ok, Task} = slg_store_api:task_state(TaskId),
            {ok, AcceptedHandler} = slg_core_task_bus:dispatch(
                Task#{scheduler_owner_id => OldScheduler}, 2000),
            true = node(AcceptedHandler) =:= peer_node(OwnerPeer),
            {_Metadata, _WorkerPid} = await_barrier(
                BarrierId, fort_complete, 'after', true),
            ok = peer:stop(maps:get(peer, OwnerPeer)),
            ok = eventually(fun() -> fort_rolled_back(BuildingId, TaskId) end,
                ?EVENTUALLY_TIMEOUT_MS),
            ok = expire_task_claim(TaskId),
            ok = assert_expired_claim(TaskId),
            ok = expire_partition_lease(Partition),
            ok = assert_expired_partition_lease(Partition),
            {ok, Recovered} = slg_store_api:recover_tasks(1000),
            true = lists:member(TaskId, Recovered),
            {ok, NewOwnership} = await_takeover(StandbyPeer, Partition, OldEpoch),
            NewOwner = maps:get(owner_id, NewOwnership),
            NewEpoch = maps:get(epoch, NewOwnership),
            NewScheduler = unique_id("fort-new-scheduler"),
            {ok, _} = slg_store_api:claim_task(TaskId, NewScheduler, 30),
            BeforeReplay = fort_authoritative_snapshot(BuildingId, TaskId),
            {error, #{class := conflict, code := world_build_task_not_ready}} =
                peer_call(StandbyPeer,
                slg_world_build_repository, complete_fort,
                [TaskId, OldScheduler, NewOwner, NewEpoch, BuildingId]),
            BeforeReplay = fort_authoritative_snapshot(BuildingId, TaskId),
            {error, #{class := not_owner}} = peer_call(StandbyPeer,
                slg_world_build_repository, complete_fort,
                [TaskId, NewScheduler, OldOwner, OldEpoch, BuildingId]),
            BeforeReplay = fort_authoritative_snapshot(BuildingId, TaskId),
            {ok, NewTask} = slg_store_api:task_state(TaskId),
            {ok, FinalHandler} = slg_core_task_bus:dispatch(
                NewTask#{scheduler_owner_id => NewScheduler}, 2000),
            true = node(FinalHandler) =:= peer_node(StandbyPeer),
            ok = eventually(fun() -> fort_completed(BuildingId, TaskId) end,
                ?EVENTUALLY_TIMEOUT_MS),
            ok = assert_fort_authority(Fixture, BuildingId, TaskId)
        after
            cleanup_fort(Fixture)
        end
    end).

-spec march_worker_and_owner_node_failures(list()) -> ok.
march_worker_and_owner_node_failures(Config) ->
    with_world_peers(Config, fun(Peers) ->
        {SourcePartition, SourcePeer, SourceOwnership,
            TargetPartition, TargetPeer, TargetOwnership, Coordinates} =
            march_partitions(Peers),
        Fixture = march_fixture(SourcePartition, TargetPartition, Coordinates),
        try
            {ok, Started = #{march_id := MarchId, arrival_task_id := ArrivalTaskId}} =
                peer_call(SourcePeer, slg_world_api, start_march,
                    [maps:get(player_id, Fixture), march_command(Fixture)]),
            ok = make_arrival_due(ArrivalTaskId, MarchId),
            OldArrivalScheduler = unique_id("arrival-old-scheduler"),
            {ok, _} = slg_store_api:claim_task(
                ArrivalTaskId, OldArrivalScheduler, 30),
            ArrivalBarrier = unique_id("march-arrive-before"),
            ok = enable_barrier(TargetPeer, ArrivalBarrier),
            TargetHandler = peer_call(TargetPeer, erlang, whereis,
                [slg_world_march_task_handler]),
            TargetSup = peer_call(TargetPeer, erlang, whereis,
                [slg_world_command_io_sup]),
            {ok, ArrivalTask} = slg_store_api:task_state(ArrivalTaskId),
            {ok, ArrivalHandler} = slg_core_task_bus:dispatch(
                ArrivalTask#{scheduler_owner_id => OldArrivalScheduler}, 2000),
            TargetHandler = ArrivalHandler,
            {_ArrivalMetadata, ArrivalWorker} = await_barrier(
                ArrivalBarrier, march_arrive, before, false),
            true = node(ArrivalWorker) =:= peer_node(TargetPeer),
            true = peer_call(TargetPeer, erlang, exit, [ArrivalWorker, kill]),
            ok = eventually(fun() ->
                handler_released(TargetPeer, TargetHandler, TargetSup)
            end, 5000),
            ok = eventually(fun() -> march_arrival_rolled_back(
                MarchId, ArrivalTaskId) end, ?EVENTUALLY_TIMEOUT_MS),
            ok = disable_barrier(TargetPeer),
            ok = expire_task_claim(ArrivalTaskId),
            ok = assert_expired_claim(ArrivalTaskId),
            {ok, ArrivalRecovered} = slg_store_api:recover_tasks(1000),
            true = lists:member(ArrivalTaskId, ArrivalRecovered),
            NewArrivalScheduler = unique_id("arrival-new-scheduler"),
            {ok, _} = slg_store_api:claim_task(
                ArrivalTaskId, NewArrivalScheduler, 30),
            TargetOwner = maps:get(owner_id, TargetOwnership),
            TargetEpoch = maps:get(epoch, TargetOwnership),
            ArrivalBeforeReplay = march_authoritative_snapshot(MarchId),
            {error, #{class := not_owner}} = peer_call(TargetPeer,
                slg_world_march_repository, arrive_march,
                [ArrivalTaskId, OldArrivalScheduler, TargetOwner, TargetEpoch, MarchId]),
            ArrivalBeforeReplay = march_authoritative_snapshot(MarchId),
            {ok, ClaimedArrival} = slg_store_api:task_state(ArrivalTaskId),
            {ok, FinalArrivalHandler} = slg_core_task_bus:dispatch(
                ClaimedArrival#{scheduler_owner_id => NewArrivalScheduler}, 2000),
            TargetHandler = FinalArrivalHandler,
            ok = eventually(fun() -> march_arrived_once(MarchId, ArrivalTaskId) end,
                ?EVENTUALLY_TIMEOUT_MS),
            ConfirmTaskId = slg_world_march:source_confirm_task_id(MarchId),
            OldConfirmScheduler = unique_id("confirm-old-scheduler"),
            {ok, _} = slg_store_api:claim_task(ConfirmTaskId, OldConfirmScheduler, 30),
            ConfirmBarrier = unique_id("march-confirm-after"),
            ok = enable_barrier(SourcePeer, ConfirmBarrier),
            {ok, ConfirmTask} = slg_store_api:task_state(ConfirmTaskId),
            {ok, ConfirmHandler} = slg_core_task_bus:dispatch(
                ConfirmTask#{scheduler_owner_id => OldConfirmScheduler}, 2000),
            true = node(ConfirmHandler) =:= peer_node(SourcePeer),
            {_ConfirmMetadata, _ConfirmWorker} = await_barrier(
                ConfirmBarrier, march_confirm, 'after', true),
            OldSourceOwner = maps:get(owner_id, SourceOwnership),
            OldSourceEpoch = maps:get(epoch, SourceOwnership),
            ok = peer:stop(maps:get(peer, SourcePeer)),
            ok = eventually(fun() -> march_confirm_rolled_back(
                MarchId, ConfirmTaskId) end, ?EVENTUALLY_TIMEOUT_MS),
            ok = expire_task_claim(ConfirmTaskId),
            ok = assert_expired_claim(ConfirmTaskId),
            ok = expire_partition_lease(SourcePartition),
            ok = assert_expired_partition_lease(SourcePartition),
            {ok, ConfirmRecovered} = slg_store_api:recover_tasks(1000),
            true = lists:member(ConfirmTaskId, ConfirmRecovered),
            {ok, NewSourceOwnership} = await_takeover(
                TargetPeer, SourcePartition, OldSourceEpoch),
            NewSourceOwner = maps:get(owner_id, NewSourceOwnership),
            NewSourceEpoch = maps:get(epoch, NewSourceOwnership),
            NewConfirmScheduler = unique_id("confirm-new-scheduler"),
            {ok, _} = slg_store_api:claim_task(
                ConfirmTaskId, NewConfirmScheduler, 30),
            ConfirmBeforeReplay = march_authoritative_snapshot(MarchId),
            {error, #{class := not_owner}} = peer_call(TargetPeer,
                slg_world_march_repository, confirm_source,
                [ConfirmTaskId, OldConfirmScheduler,
                    NewSourceOwner, NewSourceEpoch, MarchId]),
            ConfirmBeforeReplay = march_authoritative_snapshot(MarchId),
            {error, #{class := not_owner}} = peer_call(TargetPeer,
                slg_world_march_repository, confirm_source,
                [ConfirmTaskId, NewConfirmScheduler,
                    OldSourceOwner, OldSourceEpoch, MarchId]),
            ConfirmBeforeReplay = march_authoritative_snapshot(MarchId),
            {ok, ClaimedConfirm} = slg_store_api:task_state(ConfirmTaskId),
            {ok, FinalConfirmHandler} = slg_core_task_bus:dispatch(
                ClaimedConfirm#{scheduler_owner_id => NewConfirmScheduler}, 2000),
            true = node(FinalConfirmHandler) =:= peer_node(TargetPeer),
            ok = eventually(fun() -> march_completed(
                MarchId, ConfirmTaskId) end, ?EVENTUALLY_TIMEOUT_MS),
            ok = assert_march_authority(Fixture, Started, ConfirmTaskId)
        after
            cleanup_march(Fixture)
        end
    end).

%% peer 的 application 同时启动，避免启动顺序把全部 Partition 偏置给首个节点。
-spec with_world_peers(list(), fun(([map()]) -> ok)) -> ok.
with_world_peers(Config, Fun) ->
    PeerA = prepare_world_peer(stage13_b_a, Config),
    PeerB = prepare_world_peer(stage13_b_b, Config),
    Peers = [PeerA, PeerB],
    try
        ok = start_world_applications(Peers),
        lists:foreach(fun(PeerInfo) ->
            pong = net_adm:ping(peer_node(PeerInfo)),
            ok = eventually(fun() -> peer_world_ready(PeerInfo) end,
                ?EVENTUALLY_TIMEOUT_MS)
        end, Peers),
        ok = eventually(fun() -> real_handlers_visible(Peers) end,
            ?EVENTUALLY_TIMEOUT_MS),
        ReadyPeers = [PeerInfo#{owner_id => peer_owner_id(PeerInfo)} || PeerInfo <- Peers],
        try Fun(ReadyPeers)
        after
            lists:foreach(fun safe_stop_world_peer/1, ReadyPeers),
            cleanup_peer_leases(ReadyPeers)
        end
    after
        lists:foreach(fun safe_stop_world_peer/1, Peers)
    end.

-spec prepare_world_peer(atom(), list()) -> map().
prepare_world_peer(Tag, Config) ->
    Name = list_to_atom(atom_to_list(Tag) ++ "_" ++
        integer_to_list(erlang:unique_integer([positive]))),
    Cookie = atom_to_list(erlang:get_cookie()),
    {ok, Peer, Node} = peer:start_link(#{name => Name, connection => standard_io,
        args => ["-setcookie", Cookie], wait_boot => 10000}),
    ok = peer:call(Peer, code, add_paths, [code:get_path()]),
    Root = proplists:get_value(workspace_root, Config),
    ok = peer:call(Peer, application, load, [slg_core]),
    ok = peer:call(Peer, application, set_env, [slg_core, game_config_file,
        filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])]),
    ok = peer:call(Peer, application, load, [slg_store]),
    ok = peer:call(Peer, application, set_env, [slg_store, migration_directory,
        filename:join([Root, "apps", "slg_store", "priv", "migrations"])]),
    ok = peer:call(Peer, application, set_env, [slg_store, task_index_key,
        proplists:get_value(task_key, Config)]),
    ok = peer:call(Peer, application, set_env, [slg_store, partition_route_namespace,
        proplists:get_value(route_namespace, Config)]),
    {ok, _} = peer:call(Peer, application, ensure_all_started, [slg_store]),
    ok = peer:call(Peer, application, load, [slg_world]),
    ok = peer:call(Peer, application, set_env, [slg_world, bootstrap_mode, persistent]),
    ok = peer:call(Peer, application, set_env, [slg_world, bootstrap_retry_ms, 100]),
    ok = peer:call(Peer, application, set_env, [slg_world, lease_duration_seconds, 30]),
    ok = peer:call(Peer, application, set_env,
        [slg_world, lease_renew_interval_ms, 5000]),
    ok = peer:call(Peer, application, set_env, [slg_world, lease_retry_ms, 100]),
    ok = peer:call(Peer, application, set_env, [slg_world, lease_tick_ms, 50]),
    #{peer => Peer, node => Node}.

-spec start_world_applications([map()]) -> ok.
start_world_applications(Peers) ->
    Parent = self(),
    Workers = [spawn_monitor(fun() ->
        Parent ! {world_start, peer_node(PeerInfo),
            peer_call(PeerInfo, application, ensure_all_started, [slg_world])}
    end) || PeerInfo <- Peers],
    Results = receive_world_starts(length(Peers), []),
    true = lists:all(fun({_Node, {ok, _}}) -> true; (_) -> false end, Results),
    drain_down(length(Workers)),
    ok.

-spec receive_world_starts(non_neg_integer(), list()) -> list().
receive_world_starts(0, Acc) -> Acc;
receive_world_starts(Count, Acc) ->
    receive
        {world_start, Node, Result} ->
            receive_world_starts(Count - 1, [{Node, Result} | Acc])
    after ?EVENTUALLY_TIMEOUT_MS ->
        ct:fail({world_peer_start_timeout, Count, Acc})
    end.

-spec drain_down(non_neg_integer()) -> ok.
drain_down(0) -> ok;
drain_down(Count) ->
    receive
        {'DOWN', _Monitor, process, _Pid, _Reason} -> drain_down(Count - 1)
    after 2000 -> ct:fail({world_start_worker_down_timeout, Count})
    end.

-spec peer_world_ready(map()) -> boolean().
peer_world_ready(PeerInfo) ->
    case safe_peer_call(PeerInfo, slg_world_api, health, []) of
        #{bootstrap := #{status := ready}} -> true;
        _ -> false
    end.

-spec real_handlers_visible([map()]) -> boolean().
real_handlers_visible(Peers) ->
    BuildMembers = slg_core_task_bus:members(<<"world.fort.complete.v1">>),
    ArriveMembers = slg_core_task_bus:members(<<"world.march.arrive.v1">>),
    ConfirmMembers = slg_core_task_bus:members(<<"world.march.source_confirm.v1">>),
    Handlers = [{peer_call(PeerInfo, erlang, whereis, [slg_world_build_task_handler]),
        peer_call(PeerInfo, erlang, whereis, [slg_world_march_task_handler]),
        peer_node(PeerInfo)} || PeerInfo <- Peers],
    BuildHandlers = [Build || {Build, _March, _Node} <- Handlers],
    MarchHandlers = [March || {_Build, March, _Node} <- Handlers],
    lists:all(fun({Build, March, Node}) ->
        is_pid(Build) andalso is_pid(March) andalso node(Build) =:= Node
            andalso node(March) =:= Node
    end, Handlers)
        andalso lists:sort(BuildMembers) =:= lists:sort(BuildHandlers)
        andalso lists:sort(ArriveMembers) =:= lists:sort(MarchHandlers)
        andalso lists:sort(ConfirmMembers) =:= lists:sort(MarchHandlers).

-spec fort_partition([map()]) -> {tuple(), map(), map(), map()}.
fort_partition([PeerA, PeerB]) ->
    Partitions = slg_world_map:all_partition_ids(slg_world_config:world()),
    case [{Partition, PeerA, PeerB, Ownership} || Partition <- Partitions,
            {ok, Ownership = #{ownership := write_owner}} <-
                [peer_ownership(PeerA, Partition)]] ++
            [{Partition, PeerB, PeerA, Ownership} || Partition <- Partitions,
            {ok, Ownership = #{ownership := write_owner}} <-
                [peer_ownership(PeerB, Partition)]] of
        [Choice | _] -> Choice;
        [] -> ct:fail({no_world_partition_owner, ownership_diagnostics([PeerA, PeerB])})
    end.

-spec march_partitions([map()]) ->
    {tuple(), map(), map(), tuple(), map(), map(), {integer(), integer(), integer(), integer()}}.
march_partitions(Peers = [PeerA, PeerB]) ->
    World = slg_world_config:world(),
    Width = maps:get(width, World), Height = maps:get(height, World),
    PW = maps:get(partition_width, World), PH = maps:get(partition_height, World),
    Pairs = [{{1, PX, PY}, {1, PX + 1, PY},
        {((PX + 1) * PW) - 1, (PY * PH) + YOffset,
            (PX + 1) * PW, (PY * PH) + YOffset}}
        || PX <- lists:seq(0, (Width div PW) - 2),
            PY <- lists:seq(0, (Height div PH) - 1),
            YOffset <- lists:seq(1, PH - 2)],
    Candidate = case find_cross_owner_pair(Pairs, PeerA, PeerB) of
        {ok, Result} -> Result;
        error -> rebalance_cross_owner_pair(Pairs, PeerA, PeerB, Peers)
    end,
    await_exclusive_cross_owner(Candidate).

-spec await_exclusive_cross_owner(tuple()) -> tuple().
await_exclusive_cross_owner({Source, SourcePeer, _SourceOwnership,
        Target, TargetPeer, _TargetOwnership, Coordinates}) ->
    ok = eventually(fun() ->
        case {peer_ownership(SourcePeer, Source), peer_ownership(TargetPeer, Source),
                peer_ownership(SourcePeer, Target), peer_ownership(TargetPeer, Target)} of
            {{ok, #{ownership := write_owner}}, {ok, #{ownership := read_only}},
                    {ok, #{ownership := read_only}}, {ok, #{ownership := write_owner}}} -> true;
            _ -> false
        end
    end, ?EVENTUALLY_TIMEOUT_MS),
    {ok, SourceOwnership = #{ownership := write_owner}} =
        peer_ownership(SourcePeer, Source),
    {ok, TargetOwnership = #{ownership := write_owner}} =
        peer_ownership(TargetPeer, Target),
    {Source, SourcePeer, SourceOwnership, Target, TargetPeer, TargetOwnership, Coordinates}.

%% 初始并发启动不承诺 lease 会均匀分布；如果一个 peer 恰好先拿到全部 lease，
%% 通过真实的过期/接管路径把相邻目标 Partition 交给另一个 peer，再执行跨节点故障场景。
-spec rebalance_cross_owner_pair(list(), map(), map(), [map()]) -> tuple().
rebalance_cross_owner_pair([], _PeerA, _PeerB, Peers) ->
    ct:fail({no_adjacent_cross_peer_partitions, ownership_diagnostics(Peers)});
rebalance_cross_owner_pair([{Source, Target, Coordinates = {SX, SY, TX, TY}} | Rest],
        PeerA, PeerB, Peers) ->
    case {passable_pair(SX, SY, TX, TY), peer_ownership(PeerA, Source),
            peer_ownership(PeerA, Target), peer_ownership(PeerB, Source),
            peer_ownership(PeerB, Target)} of
        {true, {ok, SourceOwnership = #{ownership := write_owner}},
                {ok, #{ownership := write_owner}}, _, _} ->
            rebalance_target(Source, Target, Coordinates, PeerA, PeerB,
                SourceOwnership);
        {true, _, _, {ok, SourceOwnership = #{ownership := write_owner}},
                {ok, #{ownership := write_owner}}} ->
            rebalance_target(Source, Target, Coordinates, PeerB, PeerA,
                SourceOwnership);
        _ -> rebalance_cross_owner_pair(Rest, PeerA, PeerB, Peers)
    end.

-spec rebalance_target(tuple(), tuple(), tuple(), map(), map(), map()) -> tuple().
rebalance_target(Source, Target, Coordinates, SourcePeer, TargetPeer,
        SourceOwnership) ->
    ok = peer_call(SourcePeer, sys, suspend, [slg_world_lease_manager]),
    try
        ok = eventually(fun() ->
            case peer_ownership(TargetPeer, Target) of
                {ok, #{ownership := write_owner}} -> true;
                _ -> ok = expire_partition_lease(Target), false
            end
        end, ?EVENTUALLY_TIMEOUT_MS),
        {ok, TargetOwnership = #{ownership := write_owner}} =
            peer_ownership(TargetPeer, Target),
        {Source, SourcePeer, SourceOwnership, Target, TargetPeer,
            TargetOwnership, Coordinates}
    after
        ok = peer_call(SourcePeer, sys, resume, [slg_world_lease_manager])
    end.

-spec find_cross_owner_pair(list(), map(), map()) -> {ok, tuple()} | error.
find_cross_owner_pair([], _PeerA, _PeerB) -> error;
find_cross_owner_pair([{Source, Target, Coordinates = {SX, SY, TX, TY}} | Rest],
        PeerA, PeerB) ->
    SourceA = peer_ownership(PeerA, Source),
    SourceB = peer_ownership(PeerB, Source),
    TargetA = peer_ownership(PeerA, Target),
    TargetB = peer_ownership(PeerB, Target),
    Choice = case {SourceA, SourceB, TargetA, TargetB} of
        {{ok, SO = #{ownership := write_owner}}, _, _,
                {ok, TO = #{ownership := write_owner}}} ->
            {ok, {Source, PeerA, SO, Target, PeerB, TO, Coordinates}};
        {_, {ok, SO = #{ownership := write_owner}},
                {ok, TO = #{ownership := write_owner}}, _} ->
            {ok, {Source, PeerB, SO, Target, PeerA, TO, Coordinates}};
        _ -> error
    end,
    case Choice of
        {ok, Result} ->
            case passable_pair(SX, SY, TX, TY) of
                true -> {ok, Result};
                false -> find_cross_owner_pair(Rest, PeerA, PeerB)
            end;
        error -> find_cross_owner_pair(Rest, PeerA, PeerB)
    end.

-spec passable_pair(integer(), integer(), integer(), integer()) -> boolean().
passable_pair(SX, SY, TX, TY) ->
    case slg_store_api:query(
            <<"SELECT COUNT(*) FROM tiles WHERE world_id = 1 AND passable = TRUE "
                "AND ((x = ? AND y = ?) OR (x = ? AND y = ?))">>,
            [SX, SY, TX, TY]) of
        {ok, _, [[2]]} -> true;
        _ -> false
    end.

-spec ownership_diagnostics([map()]) -> list().
ownership_diagnostics(Peers) ->
    [{peer_node(PeerInfo), safe_peer_call(PeerInfo,
        slg_world_lease_manager, status, [])} || PeerInfo <- Peers].

-spec peer_ownership(map(), tuple()) -> {ok, map()} | {error, term()}.
peer_ownership(PeerInfo, Partition) ->
    peer_call(PeerInfo, slg_world_api, partition_ownership, [Partition]).

-spec await_takeover(map(), tuple(), pos_integer()) -> {ok, map()}.
await_takeover(PeerInfo, Partition, OldEpoch) ->
    ok = eventually(fun() ->
        case peer_ownership(PeerInfo, Partition) of
            {ok, #{ownership := write_owner, epoch := Epoch}} when Epoch > OldEpoch -> true;
            _ -> false
        end
    end, ?EVENTUALLY_TIMEOUT_MS),
    {ok, Ownership} = peer_ownership(PeerInfo, Partition),
    {ok, Ownership}.

-spec enable_barrier(map(), binary()) -> ok.
enable_barrier(PeerInfo, BarrierId) ->
    peer_call(PeerInfo, application, set_env,
        [slg_world, final_dml_test_barrier, {?MODULE, self(), BarrierId}]).

-spec disable_barrier(map()) -> ok.
disable_barrier(PeerInfo) ->
    peer_call(PeerInfo, application, set_env,
        [slg_world, final_dml_test_barrier, disabled]).

%% before/after 共用一个稳定 barrier ID。目标为 after 时，controller 显式释放 before，
%% 再保留 after 处 transaction；目标为 before 时不发送 release，直接故障注入。
-spec await_barrier(binary(), atom(), before | 'after', boolean()) -> {map(), pid()}.
await_barrier(BarrierId, TargetPoint, TargetPhase, ReleaseEarlier) ->
    receive
        {final_dml_barrier, BarrierId, Point, Phase, Metadata, WorkerPid} ->
            case {Point, Phase} of
                {TargetPoint, TargetPhase} -> {Metadata, WorkerPid};
                _ when ReleaseEarlier ->
                    WorkerPid ! {release_final_dml, BarrierId, Point, Phase},
                    await_barrier(BarrierId, TargetPoint, TargetPhase, ReleaseEarlier);
                _ -> ct:fail({unexpected_final_dml_barrier,
                    BarrierId, Point, Phase, TargetPoint, TargetPhase})
            end
    after ?BARRIER_TIMEOUT_MS ->
        ct:fail({final_dml_barrier_not_reached, BarrierId, TargetPoint, TargetPhase})
    end.

-spec handler_released(map(), pid(), pid()) -> boolean().
handler_released(PeerInfo, Handler, Sup) ->
    case {safe_peer_call(PeerInfo, erlang, is_process_alive, [Handler]),
            safe_peer_call(PeerInfo, erlang, is_process_alive, [Sup]),
            safe_peer_call(PeerInfo, sys, get_state, [Handler, 1000])} of
        {true, true, #{in_flight := InFlight}} -> map_size(InFlight) =:= 0;
        _ -> false
    end.

-spec peer_call(map(), module(), atom(), [term()]) -> term().
peer_call(#{peer := Peer}, Module, Function, Args) ->
    peer:call(Peer, Module, Function, Args).

-spec safe_peer_call(map(), module(), atom(), [term()]) -> term().
safe_peer_call(PeerInfo, Module, Function, Args) ->
    try peer_call(PeerInfo, Module, Function, Args)
    catch Class:Reason -> {peer_call_failed, Class, Reason}
    end.

-spec peer_node(map()) -> node().
peer_node(#{node := Node}) -> Node.

-spec safe_stop_world_peer(map()) -> ok.
safe_stop_world_peer(#{peer := Peer}) ->
    try peer:stop(Peer) of _ -> ok catch _:_ -> ok end.

-spec cleanup_peer_leases([map()]) -> ok.
cleanup_peer_leases(Peers) ->
    lists:foreach(fun(#{owner_id := OwnerId}) ->
        _ = slg_store_api:query(
            <<"DELETE FROM partition_leases WHERE owner_instance_id = ?">>, [OwnerId])
    end, Peers),
    ok.

-spec peer_owner_id(map()) -> binary().
peer_owner_id(PeerInfo) ->
    #{owner_id := OwnerId} = peer_call(PeerInfo, slg_world_lease_manager, status, []),
    OwnerId.

-spec fort_fixture(tuple()) -> map().
fort_fixture({1, PX, PY} = Partition) ->
    {ok, _, [[X, Y]]} = slg_store_api:query(
        <<"SELECT x, y FROM tiles WHERE world_id = 1 AND partition_x = ? "
            "AND partition_y = ? AND passable = TRUE AND MOD(x, 32) BETWEEN 1 AND 30 "
            "ORDER BY y, x LIMIT 1">>, [PX, PY]),
    Base = fixture_base(), AccountId = Base, PlayerId = Base + 1, CityId = Base + 2,
    Name = fixture_name("s13-fort"),
    ok = insert_player(AccountId, PlayerId, CityId, Name, X - 1, Y),
    lists:foreach(fun(Type) ->
        ok = slg_store_api:query(
            <<"INSERT INTO player_resources (player_id, resource_type, amount, capacity, "
                "rate_per_second, last_settled_at) VALUES (?, ?, 1000, 10000, 0, "
                "UTC_TIMESTAMP(6))">>, [PlayerId, Type])
    end, [<<"wood">>, <<"stone">>, <<"iron">>, <<"food">>]),
    #{account_id => AccountId, player_id => PlayerId, city_id => CityId,
        partition => Partition, x => X, y => Y}.

-spec march_fixture(tuple(), tuple(), {integer(), integer(), integer(), integer()}) -> map().
march_fixture(SourcePartition = {1, SPX, SPY}, TargetPartition,
        {SX, SY, TX, TY}) ->
    Base = fixture_base(), AccountId = Base, PlayerId = Base + 1,
    CityId = Base + 2, TroopId = Base + 3, Name = fixture_name("s13-march"),
    ok = insert_player(AccountId, PlayerId, CityId, Name, SX, SY),
    ok = slg_store_api:query(
        <<"INSERT INTO troops (id, player_id, city_id, world_id, x, y, "
            "partition_x, partition_y, state, unit_count) VALUES "
            "(?, ?, ?, 1, ?, ?, ?, ?, 'idle', 100)">>,
        [TroopId, PlayerId, CityId, SX, SY, SPX, SPY]),
    #{account_id => AccountId, player_id => PlayerId, city_id => CityId,
        troop_id => TroopId, source_partition => SourcePartition,
        target_partition => TargetPartition, sx => SX, sy => SY, tx => TX, ty => TY}.

-spec insert_player(pos_integer(), pos_integer(), pos_integer(), binary(), integer(), integer()) -> ok.
insert_player(AccountId, PlayerId, CityId, Name, CityX, CityY) ->
    ok = slg_store_api:query(
        <<"INSERT INTO accounts (id, account_name, password_hash) VALUES (?, ?, ?)">>,
        [AccountId, Name, binary:copy(<<"x">>, 60)]),
    ok = slg_store_api:query(
        <<"INSERT INTO players (id, account_id, world_id, player_name, "
            "player_name_normalized) VALUES (?, ?, 1, ?, ?)">>,
        [PlayerId, AccountId, Name, Name]),
    slg_store_api:query(
        <<"INSERT INTO cities (id, player_id, world_id, city_name, x, y) "
            "VALUES (?, ?, 1, 'stage13-city', ?, ?)">>,
        [CityId, PlayerId, CityX, CityY]).

-spec fort_command(map()) -> map().
fort_command(Fixture) -> #{command_id => unique_id("fort-command"),
    correlation_id => unique_id("fort-correlation"), world_id => 1,
    x => maps:get(x, Fixture), y => maps:get(y, Fixture), building_type => <<"fort">>}.

-spec march_command(map()) -> map().
march_command(Fixture) -> #{command_id => unique_id("march-command"),
    correlation_id => unique_id("march-correlation"),
    troop_id => maps:get(troop_id, Fixture), world_id => 1,
    start_x => maps:get(sx, Fixture), start_y => maps:get(sy, Fixture),
    target_x => maps:get(tx, Fixture), target_y => maps:get(ty, Fixture)}.

-spec make_fort_due(binary(), pos_integer()) -> ok.
make_fort_due(TaskId, BuildingId) ->
    ok = slg_store_api:query(
        <<"UPDATE tasks SET deadline = DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) "
            "WHERE task_id = ?">>, [TaskId]),
    slg_store_api:query(
        <<"UPDATE world_buildings SET started_at = "
            "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 2 SECOND), finish_at = "
            "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE id = ?">>, [BuildingId]).

-spec make_arrival_due(binary(), pos_integer()) -> ok.
make_arrival_due(TaskId, MarchId) ->
    ok = slg_store_api:query(
        <<"UPDATE tasks SET deadline = DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) "
            "WHERE task_id = ?">>, [TaskId]),
    slg_store_api:query(
        <<"UPDATE marches SET started_at = DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 2 SECOND), "
            "arrive_at = DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE id = ?">>,
        [MarchId]).

-spec expire_task_claim(binary()) -> ok.
expire_task_claim(TaskId) ->
    slg_store_api:query(
        <<"UPDATE tasks SET claim_until = DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) "
            "WHERE task_id = ? AND status = 'running'">>, [TaskId]).

-spec assert_expired_claim(binary()) -> ok.
assert_expired_claim(TaskId) ->
    {ok, _, [[1]]} = slg_store_api:query(
        <<"SELECT claim_until < UTC_TIMESTAMP(6) FROM tasks WHERE task_id = ? "
            "AND status = 'running'">>, [TaskId]),
    ok.

-spec expire_partition_lease(tuple()) -> ok.
expire_partition_lease({WorldId, PX, PY}) ->
    slg_store_api:query(
        <<"UPDATE partition_leases SET lease_until = "
            "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) "
            "WHERE world_id = ? AND partition_x = ? AND partition_y = ?">>,
        [WorldId, PX, PY]).

-spec assert_expired_partition_lease(tuple()) -> ok.
assert_expired_partition_lease({WorldId, PX, PY}) ->
    {ok, _, [[1]]} = slg_store_api:query(
        <<"SELECT lease_until < UTC_TIMESTAMP(6) FROM partition_leases "
            "WHERE world_id = ? AND partition_x = ? AND partition_y = ?">>,
        [WorldId, PX, PY]),
    ok.

-spec fort_rolled_back(pos_integer(), binary()) -> boolean().
fort_rolled_back(BuildingId, TaskId) ->
    case slg_store_api:query(
            <<"SELECT wb.state, t.status, t.claim_owner IS NOT NULL, "
                "(SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = wb.id "
                "AND event_type IN ('tile.changed.v1', 'task.changed.v1')) "
                "FROM world_buildings wb JOIN tasks t ON t.task_id = wb.task_id "
                "WHERE wb.id = ? AND t.task_id = ?">>, [BuildingId, TaskId]) of
        {ok, _, [[<<"constructing">>, <<"running">>, 1, 2]]} -> true;
        _ -> false
    end.

-spec fort_authoritative_snapshot(pos_integer(), binary()) -> term().
fort_authoritative_snapshot(BuildingId, TaskId) ->
    slg_store_api:query(
        <<"SELECT wb.state, wb.version, t.status, t.claim_owner, t.attempts, "
            "(SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = wb.id) "
            "FROM world_buildings wb JOIN tasks t ON t.task_id = wb.task_id "
            "WHERE wb.id = ? AND t.task_id = ?">>, [BuildingId, TaskId]).

-spec fort_completed(pos_integer(), binary()) -> boolean().
fort_completed(BuildingId, TaskId) ->
    case slg_store_api:query(
            <<"SELECT wb.state, t.status FROM world_buildings wb JOIN tasks t "
                "ON t.task_id = wb.task_id WHERE wb.id = ? AND t.task_id = ?">>,
            [BuildingId, TaskId]) of
        {ok, _, [[<<"completed">>, <<"succeeded">>]]} -> true;
        _ -> false
    end.

-spec assert_fort_authority(map(), pos_integer(), binary()) -> ok.
assert_fort_authority(Fixture, BuildingId, TaskId) ->
    PlayerId = maps:get(player_id, Fixture),
    {ok, _, [[1, <<"completed">>, <<"succeeded">>]]} = slg_store_api:query(
        <<"SELECT COUNT(*), MAX(wb.state), MAX(t.status) FROM world_buildings wb "
            "JOIN tasks t ON t.task_id = wb.task_id WHERE wb.id = ? "
            "AND wb.player_id = ? AND t.task_id = ?">>, [BuildingId, PlayerId, TaskId]),
    {ok, _, [[800, 800]]} = slg_store_api:query(
        <<"SELECT MAX(CASE WHEN resource_type = 'wood' THEN amount END), "
            "MAX(CASE WHEN resource_type = 'stone' THEN amount END) "
            "FROM player_resources WHERE player_id = ?">>, [PlayerId]),
    {ok, _, [[4, 4]]} = slg_store_api:query(
        <<"SELECT COUNT(*), COUNT(DISTINCT event_id) FROM outbox_events "
            "WHERE aggregate_id = ? AND event_type IN "
            "('tile.changed.v1', 'task.changed.v1')">>, [BuildingId]),
    ok.

-spec march_arrival_rolled_back(pos_integer(), binary()) -> boolean().
march_arrival_rolled_back(MarchId, TaskId) ->
    case slg_store_api:query(
            <<"SELECT m.state, t.status, m.source_confirm_task_id IS NULL, "
                "(SELECT COUNT(*) FROM tasks ct WHERE ct.aggregate_type = 'march' "
                "AND ct.aggregate_id = m.id AND ct.task_type = "
                "'world.march.source_confirm.v1'), "
                "(SELECT COUNT(*) FROM outbox_events oe WHERE oe.aggregate_id = m.id) "
                "FROM marches m JOIN tasks t ON t.task_id = m.arrival_task_id "
                "WHERE m.id = ? AND t.task_id = ?">>, [MarchId, TaskId]) of
        {ok, _, [[<<"marching">>, <<"running">>, 1, 0, 2]]} -> true;
        _ -> false
    end.

-spec march_arrived_once(pos_integer(), binary()) -> boolean().
march_arrived_once(MarchId, ArrivalTaskId) ->
    case slg_store_api:query(
            <<"SELECT m.state, at.status, "
                "(SELECT COUNT(*) FROM tasks ct WHERE ct.aggregate_type = 'march' "
                "AND ct.aggregate_id = m.id AND ct.task_type = "
                "'world.march.source_confirm.v1'), "
                "(SELECT COUNT(*) FROM outbox_events oe WHERE oe.aggregate_id = m.id) "
                "FROM marches m JOIN tasks at ON at.task_id = m.arrival_task_id "
                "WHERE m.id = ? AND at.task_id = ?">>, [MarchId, ArrivalTaskId]) of
        {ok, _, [[<<"awaiting_source_confirm">>, <<"succeeded">>, 1, 4]]} -> true;
        _ -> false
    end.

-spec march_confirm_rolled_back(pos_integer(), binary()) -> boolean().
march_confirm_rolled_back(MarchId, ConfirmTaskId) ->
    case slg_store_api:query(
            <<"SELECT m.state, t.status, "
                "(SELECT COUNT(*) FROM outbox_events oe WHERE oe.aggregate_id = m.id) "
                "FROM marches m JOIN tasks t ON t.task_id = m.source_confirm_task_id "
                "WHERE m.id = ? AND t.task_id = ?">>, [MarchId, ConfirmTaskId]) of
        {ok, _, [[<<"awaiting_source_confirm">>, <<"running">>, 4]]} -> true;
        _ -> false
    end.

-spec march_authoritative_snapshot(pos_integer()) -> term().
march_authoritative_snapshot(MarchId) ->
    slg_store_api:query(
        <<"SELECT m.state, m.version, m.source_confirm_task_id, "
            "(SELECT GROUP_CONCAT(CONCAT(task_type, ':', status, ':', attempts) "
            "ORDER BY task_type SEPARATOR ',') FROM tasks WHERE aggregate_type = 'march' "
            "AND aggregate_id = m.id), "
            "(SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = m.id) "
            "FROM marches m WHERE m.id = ?">>, [MarchId]).

-spec march_completed(pos_integer(), binary()) -> boolean().
march_completed(MarchId, ConfirmTaskId) ->
    case slg_store_api:query(
            <<"SELECT m.state, t.status FROM marches m JOIN tasks t "
                "ON t.task_id = m.source_confirm_task_id WHERE m.id = ? "
                "AND t.task_id = ?">>, [MarchId, ConfirmTaskId]) of
        {ok, _, [[<<"completed">>, <<"succeeded">>]]} -> true;
        _ -> false
    end.

-spec assert_march_authority(map(), map(), binary()) -> ok.
assert_march_authority(Fixture, #{march_id := MarchId,
        arrival_task_id := ArrivalTaskId}, ConfirmTaskId) ->
    TroopId = maps:get(troop_id, Fixture),
    TX = maps:get(tx, Fixture), TY = maps:get(ty, Fixture),
    {1, TPX, TPY} = maps:get(target_partition, Fixture),
    {ok, _, [[1, <<"completed">>]]} = slg_store_api:query(
        <<"SELECT COUNT(*), MAX(state) FROM marches WHERE id = ? AND troop_id = ?">>,
        [MarchId, TroopId]),
    {ok, _, [[<<"idle">>, 1, TX, TY, TPX, TPY, null]]} = slg_store_api:query(
        <<"SELECT state, world_id, x, y, partition_x, partition_y, active_march_id "
            "FROM troops WHERE id = ?">>, [TroopId]),
    {ok, _, [[2, 2, 1]]} = slg_store_api:query(
        <<"SELECT COUNT(*), SUM(status = 'succeeded'), "
            "SUM(task_type = 'world.march.source_confirm.v1') FROM tasks "
            "WHERE aggregate_type = 'march' AND aggregate_id = ? "
            "AND task_id IN (?, ?)">>, [MarchId, ArrivalTaskId, ConfirmTaskId]),
    {ok, _, [[5, 5]]} = slg_store_api:query(
        <<"SELECT COUNT(*), COUNT(DISTINCT event_id) FROM outbox_events "
            "WHERE aggregate_id = ? AND event_type IN ('march.started.v1', "
            "'march.arrived.v1', 'march.completed.v1', 'task.changed.v1')">>, [MarchId]),
    ok.

-spec cleanup_fort(map()) -> ok.
cleanup_fort(Fixture) ->
    PlayerId = maps:get(player_id, Fixture),
    _ = slg_store_api:query(
        <<"DELETE FROM websocket_deliveries WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(
        <<"DELETE FROM outbox_events WHERE recipient_player_id = ? OR aggregate_id IN "
            "(SELECT id FROM world_buildings WHERE player_id = ?)">>, [PlayerId, PlayerId]),
    _ = slg_store_api:query(
        <<"DELETE FROM tasks WHERE aggregate_type = 'world_building' AND aggregate_id IN "
            "(SELECT id FROM world_buildings WHERE player_id = ?)">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM processed_commands WHERE owner_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM world_buildings WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM player_resources WHERE player_id = ?">>, [PlayerId]),
    cleanup_player_rows(Fixture),
    cleanup_partition(maps:get(partition, Fixture)),
    ok.

-spec cleanup_march(map()) -> ok.
cleanup_march(Fixture) ->
    TroopId = maps:get(troop_id, Fixture), PlayerId = maps:get(player_id, Fixture),
    _ = slg_store_api:query(
        <<"DELETE FROM websocket_deliveries WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(
        <<"DELETE FROM outbox_events WHERE recipient_player_id = ? OR aggregate_id IN "
            "(SELECT id FROM marches WHERE troop_id = ?)">>, [PlayerId, TroopId]),
    _ = slg_store_api:query(
        <<"DELETE FROM tasks WHERE aggregate_type = 'march' AND aggregate_id IN "
            "(SELECT id FROM marches WHERE troop_id = ?)">>, [TroopId]),
    _ = slg_store_api:query(<<"UPDATE troops SET active_march_id = NULL WHERE id = ?">>, [TroopId]),
    _ = slg_store_api:query(<<"DELETE FROM processed_commands WHERE owner_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM marches WHERE troop_id = ?">>, [TroopId]),
    _ = slg_store_api:query(<<"DELETE FROM troops WHERE id = ?">>, [TroopId]),
    cleanup_player_rows(Fixture),
    cleanup_partition(maps:get(source_partition, Fixture)),
    cleanup_partition(maps:get(target_partition, Fixture)),
    ok.

-spec cleanup_player_rows(map()) -> ok.
cleanup_player_rows(Fixture) ->
    PlayerId = maps:get(player_id, Fixture), AccountId = maps:get(account_id, Fixture),
    _ = slg_store_api:query(<<"DELETE FROM player_leases WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM cities WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]),
    ok.

-spec cleanup_partition(tuple()) -> ok.
cleanup_partition({WorldId, PX, PY}) ->
    _ = slg_store_api:query(
        <<"DELETE FROM partition_leases WHERE world_id = ? AND partition_x = ? "
            "AND partition_y = ?">>, [WorldId, PX, PY]),
    ok.

-spec fixture_base() -> pos_integer().
fixture_base() ->
    (erlang:system_time(microsecond) * 100 +
        erlang:unique_integer([positive, monotonic]) rem 100) * 10.

-spec unique_id(string()) -> binary().
unique_id(Prefix) -> iolist_to_binary([Prefix, "-",
    integer_to_binary(erlang:system_time(microsecond)), "-",
    integer_to_binary(erlang:unique_integer([positive, monotonic]))]).

-spec fixture_name(string()) -> binary().
fixture_name(Prefix) -> iolist_to_binary([Prefix, "-",
    binary:encode_hex(crypto:strong_rand_bytes(8), lowercase)]).

%% callback 在真实 transaction worker 中运行。每次 phase 都必须由 controller 明确
%% release；超时直接令 transaction 失败，不能静默越过故障注入点。
-spec await_final_dml(pid(), binary(), atom(), before | 'after', map()) -> ok.
await_final_dml(Controller, BarrierId, Point, Phase, Metadata) ->
    Controller ! {final_dml_barrier, BarrierId, Point, Phase, Metadata, self()},
    receive
        {release_final_dml, BarrierId, Point, Phase} -> ok
    after ?BARRIER_TIMEOUT_MS ->
        error({final_dml_barrier_timeout, BarrierId, Point, Phase})
    end.

-spec default_schema(string()) -> boolean().
default_schema(Schema) ->
    lists:member(string:lowercase(Schema),
        ["slg", "slg_dev", "slg_test", "test", "development", "mysql"]).

-spec eventually(fun(() -> term()), integer()) -> ok | {error, timeout, term()}.
eventually(Predicate, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    eventually_until(Predicate, Deadline, undefined).

-spec eventually_until(fun(() -> term()), integer(), term()) ->
    ok | {error, timeout, term()}.
eventually_until(Predicate, Deadline, _Last) ->
    Observation = try Predicate() catch Class:Reason -> {Class, Reason} end,
    case Observation of
        true -> ok;
        _ ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> {error, timeout, Observation};
                false -> receive after 50 -> ok end,
                    eventually_until(Predicate, Deadline, Observation)
            end
    end.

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
