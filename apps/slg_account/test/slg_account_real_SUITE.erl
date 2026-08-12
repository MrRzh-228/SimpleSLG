-module(slg_account_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([registration_saga_resume/1, registration_terminal_failure/1,
    registration_login_refresh_logout/1, resource_lazy_settlement/1,
    settlement_commit_fence/1, resource_async_backpressure/1,
    building_upgrade_idempotency/1, http_and_binary_websocket_auth/1,
    utc_seconds/0, settle_resources/4, renew_lease/4]).

-spec all() -> [atom()].
all() -> [registration_saga_resume, registration_terminal_failure,
    registration_login_refresh_logout, resource_lazy_settlement, settlement_commit_fence,
    resource_async_backpressure, building_upgrade_idempotency,
    http_and_binary_websocket_auth].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case os:getenv("SLG_REAL_DB_TESTS") of
        "true" ->
            ok = ensure_loaded(slg_account),
            ok = ensure_loaded(slg_gateway),
            ok = ensure_loaded(slg_core),
            ok = ensure_loaded(slg_store),
            ok = ensure_loaded(slg_world),
            %% rebar3 CT 的 test profile 不复制应用 priv 目录；显式指向工作区配置，
            %% 仍使用同一份版本化 game config，而不是为测试伪造数值。
            ok = application:set_env(slg_core, game_config_file,
                filename:join([workspace_root(), "apps", "slg_core", "priv", "game.v1.json"])),
            ok = application:set_env(slg_store, migration_directory,
                filename:join([workspace_root(), "apps", "slg_store", "priv", "migrations"])),
            ok = application:set_env(slg_account, bcrypt_log_rounds, 4),
            ok = application:set_env(slg_account, jwt_secret,
                <<"real-test-jwt-secret-at-least-32-bytes-long">>),
            ok = application:set_env(slg_gateway, http_port, 0),
            {ok, _} = application:ensure_all_started(slg_account),
            {ok, _} = application:ensure_all_started(slg_scheduler),
            true = slg_account_password_server:ready(),
            {ok, _} = application:ensure_all_started(slg_gateway),
            {ok, _} = application:ensure_all_started(inets),
            ok = wait_until(fun storage_ready/0, 10000),
            {ok, _} = slg_store_api:migrate(),
            ok = application:set_env(slg_world, bootstrap_mode, persistent),
            ok = application:set_env(slg_world, bootstrap_retry_ms, 100),
            {ok, _} = application:ensure_all_started(slg_world),
            ok = wait_until(fun() -> maps:get(ready, slg_world_api:health(), false) end,
                120000),
            Config;
        _ -> {skip, "set SLG_REAL_DB_TESTS=true to run account integration tests"}
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    _ = application:stop(slg_gateway),
    _ = application:stop(slg_world),
    _ = application:stop(slg_account),
    ok.

%% @doc 真实 MySQL 验证：同 command_id 重放不重复扣费；完成 task 即使被再次执行也不会二次升级。
-spec building_upgrade_idempotency(list()) -> ok.
building_upgrade_idempotency(_Config) ->
    {AccountName, RegistrationCommandId} = unique_account("building"),
    Registration = #{command_id => RegistrationCommandId,
        correlation_id => unique_id("building-registration-correlation"),
        account_name => AccountName, password => <<"building-integration-password-123">>},
    {ok, #{account_id := AccountId, player := #{player_id := PlayerId}}} =
        slg_account_api:register(Registration),
    {ok, Snapshot0} = slg_player_api:snapshot(PlayerId),
    [Building0 | _] = maps:get(buildings, Snapshot0),
    BuildingId = maps:get(building_id, Building0),
    Wood0 = resource_amount(<<"wood">>, maps:get(resources, Snapshot0)),
    Command = #{command_id => unique_id("building-upgrade-command"),
        correlation_id => unique_id("building-upgrade-correlation"), building_id => BuildingId},
    {ok, First = #{task_id := TaskId, building := #{state := <<"upgrading">>}}} =
        slg_player_api:upgrade_building(PlayerId, Command),
    {ok, First} = slg_player_api:upgrade_building(PlayerId, Command),
    %% 响应中是同一事务扣费后的快照；重复命令返回完全相同的持久结果。
    100 = Wood0 - resource_amount(<<"wood">>, maps:get(resources, First)),
    %% 注入可复现的时间窗口：旧速率从 last_settled_at 运行 10 秒后建筑完成，
    %% scheduler 再迟到 10 秒。完成事务只能按旧速率增加 10 木材，不能追溯使用新速率。
    ok = slg_store_api:query(<<"UPDATE player_resources SET amount = 900, "
        "last_settled_at = DATE_SUB(UTC_TIMESTAMP(0), INTERVAL 20 SECOND) "
        "WHERE player_id = ? AND resource_type = 'wood'">>, [PlayerId]),
    ok = slg_store_api:query(<<"UPDATE city_buildings b JOIN cities c ON c.id = b.city_id "
        "JOIN player_resources r ON r.player_id = c.player_id AND r.resource_type = 'wood' "
        "SET b.finish_at = TIMESTAMPADD(SECOND, 10, r.last_settled_at) "
        "WHERE b.task_id = ?">>, [TaskId]),
    ok = slg_store_api:query(<<"UPDATE tasks SET deadline = "
        "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE task_id = ?">>, [TaskId]),
    {ok, _} = slg_scheduler_api:run_task_once(),
    ok = wait_until(fun() -> task_succeeded(TaskId) end, 5000),
    {ok, _ResourceColumns, [[910, 2]]} = slg_store_api:query(
        <<"SELECT amount, rate_per_second FROM player_resources "
            "WHERE player_id = ? AND resource_type = 'wood'">>, [PlayerId]),
    {ok, Snapshot2} = slg_player_api:snapshot(PlayerId),
    [Building2 | _] = [Building || Building <- maps:get(buildings, Snapshot2),
        maps:get(building_id, Building) =:= BuildingId],
    2 = maps:get(level, Building2),
    %% 模拟完成回调的迟到重放；completed_task_id 使其成为只读成功。
    {ok, #{outcome := already_completed}} =
        slg_player_repository:complete_building_upgrade(TaskId, PlayerId, BuildingId, 2),
    {ok, Snapshot3} = slg_player_api:snapshot(PlayerId),
    [Building3 | _] = [Building || Building <- maps:get(buildings, Snapshot3),
        maps:get(building_id, Building) =:= BuildingId],
    2 = maps:get(level, Building3),
    cleanup(AccountId, RegistrationCommandId),
    ok.

-spec registration_saga_resume(list()) -> ok.
registration_saga_resume(_Config) ->
    {AccountName, CommandId} = unique_account("saga"),
    CorrelationId = unique_id("saga-correlation"),
    Password = <<"saga-integration-password-123">>,
    {ok, PasswordHash} = slg_account_password:hash(Password),
    {ok, RequestHash} = slg_account_token:request_hash([AccountName, <<0>>, Password]),
    {ok, RegistrationId} = slg_account_token:registration_id(CommandId),
    World = slg_player_api:registration_world(),
    {ok, Created} = slg_account_repository:register(CommandId, CorrelationId,
        RequestHash, AccountName, PasswordHash, RegistrationId, World),
    AccountId = maps:get(account_id, Created),
    {ok, #{status := account_created}} = slg_player_api:registration_status(RegistrationId),
    {ok, #{status := completed, player := #{player_id := PlayerId}}} =
        slg_account_api:registration_status(RegistrationId),
    %% 完成后重复恢复只读取 MySQL Saga，不产生第二份玩家聚合或 Outbox。
    {ok, #{status := completed, player_id := PlayerId}} =
        slg_player_api:resume_registration(RegistrationId),
    {ok, Created} = slg_account_repository:register(CommandId, CorrelationId,
        RequestHash, AccountName, PasswordHash, RegistrationId, World),
    {ok, #{status := completed, player_id := PlayerId}} =
        slg_player_api:registration_status(RegistrationId),
    OwnerA = unique_id("lease-owner-a"),
    OwnerB = unique_id("lease-owner-b"),
    {ok, Epoch1} = slg_player_repository:acquire_lease(PlayerId, OwnerA, 30),
    {error, #{class := not_owner, retryable := true}} =
        slg_player_repository:acquire_lease(PlayerId, OwnerB, 30),
    %% 显式过期避免分布式测试依赖真实等待；接管后 epoch 必须递增且旧 owner 被 fencing。
    ok = slg_store_api:query(<<"UPDATE player_leases SET lease_until = "
        "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE player_id = ?">>, [PlayerId]),
    {ok, Epoch2} = slg_player_repository:acquire_lease(PlayerId, OwnerB, 30),
    true = Epoch2 > Epoch1,
    {error, #{class := not_owner, retryable := true}} =
        slg_player_repository:renew_lease(PlayerId, OwnerA, Epoch1, 30),
    ok = slg_store_api:query(<<"DELETE FROM player_leases WHERE player_id = ?">>, [PlayerId]),
    assert_initialized_once(AccountId, PlayerId),
    cleanup(AccountId, CommandId),
    ok.

-spec registration_terminal_failure(list()) -> ok.
registration_terminal_failure(_Config) ->
    {AccountName, CommandId} = unique_account("terminal"),
    CorrelationId = unique_id("terminal-correlation"),
    Password = <<"terminal-integration-password-123">>,
    {ok, PasswordHash} = slg_account_password:hash(Password),
    {ok, RequestHash} = slg_account_token:request_hash([AccountName, <<0>>, Password]),
    {ok, RegistrationId} = slg_account_token:registration_id(CommandId),
    World = slg_player_api:registration_world(),
    {ok, Created} = slg_account_repository:register(CommandId, CorrelationId,
        RequestHash, AccountName, PasswordHash, RegistrationId, World),
    AccountId = maps:get(account_id, Created),
    OtherWorldId = 1000000000 + erlang:unique_integer([positive]),
    ok = slg_store_api:query(<<"INSERT INTO worlds "
        "(id, world_name, width, height) VALUES (?, ?, ?, ?)">>,
        [OtherWorldId, unique_id("terminal-world"), maps:get(width, World),
            maps:get(height, World)]),
    ok = slg_store_api:query(<<"UPDATE registration_sagas SET world_id = ? "
        "WHERE registration_id = ?">>, [OtherWorldId, RegistrationId]),
    {ok, Failed = #{status := failed,
        last_error_code := <<"registration_world_mismatch">>}} =
        slg_account_api:registration_status(RegistrationId),
    {ok, Failed} = slg_account_api:registration_status(RegistrationId),
    {ok, _Columns, [[<<"failed">>, <<"registration_world_mismatch">>]]} =
        slg_store_api:query(<<"SELECT status, last_error_code FROM registration_sagas "
            "WHERE registration_id = ?">>, [RegistrationId]),
    cleanup(AccountId, CommandId),
    ok = slg_store_api:query(<<"DELETE FROM worlds WHERE id = ?">>, [OtherWorldId]),
    ok.

-spec registration_login_refresh_logout(list()) -> ok.
registration_login_refresh_logout(_Config) ->
    {AccountName, CommandId} = unique_account("direct"),
    CorrelationId = unique_id("direct-correlation"),
    Password = <<"integration-password-123">>,
    Request = #{command_id => CommandId, correlation_id => CorrelationId,
        account_name => AccountName, password => Password},
    {ok, Registered} = slg_account_api:register(Request),
    {ok, Registered} = slg_account_api:register(Request),
    #{registration_status := completed, registration_id := RegistrationId,
        player := #{player_id := PlayerId}} = Registered,
    {ok, #{status := completed, player_id := PlayerId}} =
        slg_account_api:registration_status(RegistrationId),
    {error, #{class := conflict, code := command_id_reused}} =
        slg_account_api:register(Request#{account_name => <<"another_account">>}),
    {error, #{class := unauthenticated}} = slg_account_api:login(#{
        command_id => unique_id("bad-login-command"),
        correlation_id => unique_id("bad-login-correlation"),
        account_name => AccountName, password => <<"wrong-password">>}),
    LoginRequest = #{command_id => unique_id("login-command"),
        correlation_id => unique_id("login-correlation"),
        account_name => AccountName, password => Password},
    {ok, Login} = slg_account_api:login(LoginRequest),
    {ok, Login} = slg_account_api:login(LoginRequest),
    #{player := #{player_id := PlayerId}} = Login,
    {ok, #{account_id := AccountId}} =
        slg_account_api:verify_access_token(maps:get(access_token, Login)),
    AccountId = maps:get(account_id, Registered),
    {ok, _OutboxColumns, [[CorrelationId]]} = slg_store_api:query(
        <<"SELECT correlation_id FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.registered'">>, [AccountId]),
    {ok, _SessionEventColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.session.created'">>, [AccountId]),
    assert_initialized_once(AccountId, PlayerId),
    ok = session_replacement(AccountId, PlayerId),
    OldPlayerPid = global:whereis_name({slg_player, PlayerId}),
    true = is_pid(OldPlayerPid),
    exit(OldPlayerPid, kill),
    {ok, NewPlayerPid} = wait_for_recovered_player(PlayerId, OldPlayerPid, 5000),
    true = NewPlayerPid =/= OldPlayerPid,
    {ok, #{player_id := PlayerId}} = slg_player_api:snapshot(PlayerId),
    OldRefresh = maps:get(refresh_token, Login),
    RefreshCommandId = unique_id("refresh-command"),
    RefreshRequest = #{command_id => RefreshCommandId,
        correlation_id => unique_id("refresh-correlation"), refresh_token => OldRefresh},
    {ok, Refreshed} = slg_account_api:refresh(RefreshRequest),
    {ok, Refreshed} = slg_account_api:refresh(RefreshRequest),
    true = OldRefresh =/= maps:get(refresh_token, Refreshed),
    {error, #{class := unauthenticated}} =
        slg_account_api:refresh(RefreshRequest#{command_id => unique_id("refresh-stale")}),
    ok = slg_store_api:query(<<"UPDATE accounts SET status = 0 WHERE id = ?">>, [AccountId]),
    {error, #{class := unauthenticated}} = slg_account_api:refresh(RefreshRequest),
    {error, #{class := unauthenticated}} = slg_account_api:refresh(#{
        command_id => unique_id("refresh-disabled"),
        correlation_id => unique_id("disabled-correlation"),
        refresh_token => maps:get(refresh_token, Refreshed)}),
    LogoutRequest = #{command_id => unique_id("logout-command"),
        correlation_id => unique_id("logout-correlation"),
        refresh_token => maps:get(refresh_token, Refreshed)},
    {ok, LoggedOut} = slg_account_api:logout(LogoutRequest),
    {ok, LoggedOut} = slg_account_api:logout(LogoutRequest),
    {ok, _EventColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.session.revoked'">>, [AccountId]),
    cleanup(AccountId, CommandId),
    ok.

-spec resource_lazy_settlement(list()) -> ok.
resource_lazy_settlement(_Config) ->
    {AccountName, CommandId} = unique_account("resources"),
    Request = #{command_id => CommandId, correlation_id => unique_id("resource-correlation"),
        account_name => AccountName, password => <<"resource-integration-password-123">>},
    {ok, #{account_id := AccountId, player := #{player_id := PlayerId}}} =
        slg_account_api:register(Request),
    PreviousClock = application:get_env(slg_core, clock_module),
    PreviousTestTime = application:get_env(slg_core, test_utc_seconds),
    Now = 1700000000,
    ok = application:set_env(slg_core, clock_module, ?MODULE),
    ok = application:set_env(slg_core, test_utc_seconds, Now),
    try
        ok = set_resource(PlayerId, <<"wood">>, 100, 200, 3, Now - 10),
        ok = set_resource(PlayerId, <<"stone">>, 195, 200, 2, Now - 10),
        ok = set_resource(PlayerId, <<"iron">>, 100, 200, 0, Now - 10),
        ok = set_resource(PlayerId, <<"food">>, 100, 200, 1, Now + 10),
        {ok, Snapshot1} = slg_player_api:snapshot(PlayerId),
        assert_resource(Snapshot1, <<"wood">>, 130, 2),
        assert_resource(Snapshot1, <<"stone">>, 200, 2),
        assert_resource(Snapshot1, <<"iron">>, 100, 2),
        assert_resource(Snapshot1, <<"food">>, 100, 1),
        %% 同一 wall-clock 的重复读取不得再次产出或推进版本。
        {ok, Snapshot1Again} = slg_player_api:snapshot(PlayerId),
        assert_resource(Snapshot1Again, <<"wood">>, 130, 2),
        OldPid = global:whereis_name({slg_player, PlayerId}),
        true = is_pid(OldPid),
        {OldOwnerId, OldEpoch} = lease_identity(PlayerId),
        exit(OldPid, kill),
        {ok, NewPid} = wait_for_recovered_player(PlayerId, OldPid, 5000),
        true = NewPid =/= OldPid,
        {NewOwnerId, NewEpoch} = lease_identity(PlayerId),
        true = NewOwnerId =/= OldOwnerId,
        true = NewEpoch > OldEpoch,
        %% 同 BEAM 快速恢复也必须换 incarnation 并递增 epoch；旧 worker 的迟到写被 DB fencing。
        {error, #{class := not_owner, retryable := true}} =
            slg_player_repository:settle_resources(
                PlayerId, OldOwnerId, OldEpoch, Now + 1),
        {ok, Recovered} = slg_player_api:snapshot(PlayerId),
        assert_resource(Recovered, <<"wood">>, 130, 2),
        ok = application:set_env(slg_core, test_utc_seconds, Now + 5),
        {ok, Snapshot2} = slg_player_api:snapshot(PlayerId),
        assert_resource(Snapshot2, <<"wood">>, 145, 3),
        assert_resource(Snapshot2, <<"stone">>, 200, 3),
        assert_resource(Snapshot2, <<"food">>, 100, 1),
        ok = assert_old_epoch_cannot_settle(PlayerId, Now + 20)
    after
        stop_player(PlayerId),
        restore_env(slg_core, clock_module, PreviousClock),
        restore_env(slg_core, test_utc_seconds, PreviousTestTime),
        cleanup(AccountId, CommandId)
    end,
    ok.

-spec lease_identity(pos_integer()) -> {binary(), pos_integer()}.
lease_identity(PlayerId) ->
    {ok, _Columns, [[OwnerId0, Epoch]]} = slg_store_api:query(
        <<"SELECT owner_instance_id, epoch FROM player_leases WHERE player_id = ?">>,
        [PlayerId]),
    {iolist_to_binary(OwnerId0), Epoch}.

-spec utc_seconds() -> non_neg_integer().
utc_seconds() -> application:get_env(slg_core, test_utc_seconds, 1700000000).

-spec set_resource(pos_integer(), binary(), non_neg_integer(), non_neg_integer(),
    non_neg_integer(), non_neg_integer()) -> ok.
set_resource(PlayerId, Type, Amount, Capacity, Rate, LastSettledSeconds) ->
    slg_store_api:query(<<"UPDATE player_resources SET amount = ?, capacity = ?, "
        "rate_per_second = ?, last_settled_at = FROM_UNIXTIME(?), version = 1 "
        "WHERE player_id = ? AND resource_type = ?">>,
        [Amount, Capacity, Rate, LastSettledSeconds, PlayerId, Type]).

-spec assert_resource(map(), binary(), non_neg_integer(), pos_integer()) -> ok.
assert_resource(Snapshot, Type, Amount, Version) ->
    Resources = maps:get(resources, Snapshot),
    Resource = hd([Value || Value = #{resource_type := ResourceType} <- Resources,
        ResourceType =:= Type]),
    Amount = maps:get(amount, Resource),
    Version = maps:get(version, Resource),
    ok.

-spec assert_old_epoch_cannot_settle(pos_integer(), non_neg_integer()) -> ok.
assert_old_epoch_cannot_settle(PlayerId, Now) ->
    OldPlayerPid = global:whereis_name({slg_player, PlayerId}),
    true = is_pid(OldPlayerPid),
    Monitor = erlang:monitor(process, OldPlayerPid),
    {ok, _Columns, [[OwnerId0, Epoch]]} = slg_store_api:query(
        <<"SELECT owner_instance_id, epoch FROM player_leases WHERE player_id = ?">>,
        [PlayerId]),
    OwnerId = iolist_to_binary(OwnerId0),
    {ok, _BeforeColumns, [[AmountBefore, VersionBefore]]} = slg_store_api:query(
        <<"SELECT amount, version FROM player_resources "
            "WHERE player_id = ? AND resource_type = 'wood'">>, [PlayerId]),
    ok = slg_store_api:query(<<"UPDATE player_leases SET lease_until = "
        "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE player_id = ?">>, [PlayerId]),
    {ok, NewEpoch} = slg_player_repository:acquire_lease(PlayerId,
        unique_id("resource-takeover"), 30),
    true = NewEpoch > Epoch,
    {error, #{class := not_owner, retryable := true}} =
        slg_player_repository:settle_resources(PlayerId, OwnerId, Epoch, Now),
    %% facade 仍可能短暂路由到旧进程，但同一 DB fencing 校验必须令其拒写并退出。
    {error, #{class := not_owner, retryable := true}} = slg_player_api:snapshot(PlayerId),
    receive
        {'DOWN', Monitor, process, OldPlayerPid, _Reason} -> ok
    after 5000 -> ct:fail({stale_player_did_not_stop, PlayerId})
    end,
    {ok, _AfterColumns, [[AmountBefore, VersionBefore]]} = slg_store_api:query(
        <<"SELECT amount, version FROM player_resources "
            "WHERE player_id = ? AND resource_type = 'wood'">>, [PlayerId]),
    ok.

%% @doc 结算开始时 lease 有效，但等待资源行锁期间到期；事务末尾 fencing 必须回滚全部更新。
-spec settlement_commit_fence(list()) -> ok.
settlement_commit_fence(_Config) ->
    {AccountName, CommandId} = unique_account("commit_fence"),
    Request = #{command_id => CommandId, correlation_id => unique_id("fence-correlation"),
        account_name => AccountName, password => <<"commit-fence-password-123">>},
    {ok, #{account_id := AccountId, player := #{player_id := PlayerId}}} =
        slg_account_api:register(Request),
    OwnerId = unique_id("commit-fence-owner"),
    try
        {ok, Epoch} = slg_player_repository:acquire_lease(PlayerId, OwnerId, 30),
        Now = slg_core_api:utc_seconds(),
        ok = set_resource(PlayerId, <<"wood">>, 100, 200, 3, Now - 10),
        {ok, _BeforeColumns, [[AmountBefore, VersionBefore]]} = slg_store_api:query(
            <<"SELECT amount, version FROM player_resources "
                "WHERE player_id = ? AND resource_type = 'wood'">>, [PlayerId]),
        {HolderPid, HolderMonitor} = start_resource_lock_holder(PlayerId, self()),
        receive
            {resource_lock_held, HolderPid} -> ok
        after 5000 -> ct:fail(resource_lock_not_acquired)
        end,
        %% 两秒足以让被测事务完成首次 lease 校验并阻塞在资源锁；之后按可观察的 DB
        %% deadline 等待到期，不用 sleep 猜测事务进度。
        ok = slg_store_api:query(<<"UPDATE player_leases SET lease_until = "
            "TIMESTAMPADD(SECOND, 2, UTC_TIMESTAMP(6)) WHERE player_id = ?">>, [PlayerId]),
        {SettlementPid, SettlementMonitor} = spawn_monitor(fun() ->
            Result = slg_player_repository:settle_resources(
                PlayerId, OwnerId, Epoch, Now + 20),
            exit({settlement_result, Result})
        end),
        ok = wait_until(fun() -> lease_expired(PlayerId) end, 5000),
        HolderPid ! release_resource_lock,
        receive
            {'DOWN', HolderMonitor, process, HolderPid, normal} -> ok;
            {'DOWN', HolderMonitor, process, HolderPid, Reason} ->
                ct:fail({resource_lock_holder_failed, Reason})
        after 5000 -> ct:fail(resource_lock_holder_did_not_stop)
        end,
        receive
            {'DOWN', SettlementMonitor, process, SettlementPid,
                    {settlement_result,
                        {error, #{class := not_owner, retryable := true}}}} -> ok;
            {'DOWN', SettlementMonitor, process, SettlementPid, Reason2} ->
                ct:fail({unexpected_settlement_result, Reason2})
        after 5000 -> ct:fail(settlement_did_not_finish)
        end,
        {ok, _AfterColumns, [[AmountBefore, VersionBefore]]} = slg_store_api:query(
            <<"SELECT amount, version FROM player_resources "
                "WHERE player_id = ? AND resource_type = 'wood'">>, [PlayerId])
    after
        cleanup(AccountId, CommandId)
    end,
    ok.

%% @doc 慢结算只占用临时 worker；owner callback 继续合并请求并对超限请求立即背压。
-spec resource_async_backpressure(list()) -> ok.
resource_async_backpressure(_Config) ->
    {AccountName, CommandId} = unique_account("async_io"),
    Request = #{command_id => CommandId, correlation_id => unique_id("async-correlation"),
        account_name => AccountName, password => <<"async-io-password-123">>},
    {ok, #{account_id := AccountId, player := #{player_id := PlayerId}}} =
        slg_account_api:register(Request),
    {ok, BaselineSnapshot} = slg_player_api:snapshot(PlayerId),
    PlayerPid = global:whereis_name({slg_player, PlayerId}),
    true = is_pid(PlayerPid),
    PreviousIoModule = application:get_env(slg_player, io_module),
    PreviousMaxPending = application:get_env(slg_player, max_pending_io_requests),
    PreviousController = application:get_env(slg_player, test_io_controller),
    PreviousMode = application:get_env(slg_player, test_io_mode),
    ok = application:set_env(slg_player, io_module, ?MODULE),
    ok = application:set_env(slg_player, max_pending_io_requests, 2),
    ok = application:set_env(slg_player, test_io_controller, self()),
    ok = application:set_env(slg_player, test_io_mode, slow),
    try
        CallerA = start_snapshot_caller(a, PlayerId, self()),
        WorkerPid = receive
            {test_settlement_started, Pid, PlayerId} -> Pid
        after 5000 -> ct:fail(settlement_worker_not_started)
        end,
        CallerB = start_snapshot_caller(b, PlayerId, self()),
        ok = wait_until(fun() ->
            case sys:get_state(PlayerPid, 1000) of
                #{pending_request_count := 2,
                    io_task := #{kind := settlement, pid := WorkerPid}} -> true;
                _ -> false
            end
        end, 2000),
        %% sys:get_state 能在 worker 挂起时返回，证明玩家 callback 没有被 MySQL 操作占住。
        {error, #{code := player_io_backpressure, retryable := true}} =
            slg_player_api:snapshot(PlayerId),
        WorkerPid ! {complete_test_settlement, maps:get(resources, BaselineSnapshot)},
        {ok, _} = await_snapshot_caller(CallerA, a),
        {ok, _} = await_snapshot_caller(CallerB, b),
        ok = wait_until(fun() ->
            case sys:get_state(PlayerPid, 1000) of
                #{pending_request_count := 0, io_task := undefined} -> true;
                _ -> false
            end
        end, 2000),
        ok = application:set_env(slg_player, test_io_mode, crash),
        {error, #{code := player_io_worker_failed, retryable := true}} =
            slg_player_api:snapshot(PlayerId),
        true = is_process_alive(PlayerPid),
        ok = application:set_env(slg_player, io_module, slg_player_repository),
        {ok, _RecoveredSnapshot} = slg_player_api:snapshot(PlayerId)
    after
        restore_env(slg_player, io_module, PreviousIoModule),
        restore_env(slg_player, max_pending_io_requests, PreviousMaxPending),
        restore_env(slg_player, test_io_controller, PreviousController),
        restore_env(slg_player, test_io_mode, PreviousMode),
        stop_player(PlayerId),
        cleanup(AccountId, CommandId)
    end,
    ok.

%% slg_player_io 测试 provider：慢路径由用例显式释放，崩溃路径验证 monitor 恢复。
-spec settle_resources(pos_integer(), binary(), pos_integer(), non_neg_integer()) ->
    {ok, [map()]} | {error, map()}.
settle_resources(PlayerId, OwnerId, Epoch, NowSeconds) ->
    case application:get_env(slg_player, test_io_mode, delegate) of
        slow ->
            Controller = application:get_env(slg_player, test_io_controller, undefined),
            Controller ! {test_settlement_started, self(), PlayerId},
            receive
                {complete_test_settlement, Resources} -> {ok, Resources}
            after 5000 -> exit(test_settlement_timeout)
            end;
        crash -> exit(injected_settlement_worker_crash);
        delegate -> slg_player_repository:settle_resources(
            PlayerId, OwnerId, Epoch, NowSeconds)
    end.

-spec renew_lease(pos_integer(), binary(), pos_integer(), pos_integer()) ->
    {ok, pos_integer()} | {error, map()}.
renew_lease(PlayerId, OwnerId, Epoch, DurationSeconds) ->
    slg_player_repository:renew_lease(PlayerId, OwnerId, Epoch, DurationSeconds).

-spec http_and_binary_websocket_auth(list()) -> ok.
http_and_binary_websocket_auth(_Config) ->
    {AccountName, CommandId} = unique_account("http"),
    Password = <<"http-integration-password-123">>,
    {ok, Port} = slg_gateway_http:port(),
    RegisterBody = json:encode(#{command_id => CommandId, account_name => AccountName,
        password => Password}),
    {200, _LiveJson} = get_json(Port, "/health/live"),
    {200, _ReadyJson} = get_json(Port, "/health/ready"),
    {201, RegisterJson} = post_json(Port, "/v1/accounts/register", RegisterBody),
    #{<<"data">> := #{<<"registration_id">> := RegistrationId,
        <<"registration_status">> := <<"completed">>,
        <<"player">> := #{<<"player_id">> := RegisteredPlayerId}}} = RegisterJson,
    {200, #{<<"data">> := #{<<"status">> := <<"completed">>,
        <<"player_id">> := RegisteredPlayerId}}} =
        get_json(Port, "/v1/registrations/" ++ binary_to_list(RegistrationId)),
    LoginBody = json:encode(#{command_id => unique_id("http-login"),
        account_name => AccountName, password => Password}),
    {200, LoginJson} = post_json(Port, "/v1/sessions", LoginBody),
    #{<<"data">> := #{<<"access_token">> := AccessToken,
        <<"refresh_token">> := RefreshToken}} = LoginJson,
    RefreshBody = json:encode(#{command_id => unique_id("http-refresh"),
        refresh_token => RefreshToken}),
    {200, #{<<"data">> := RefreshData}} =
        post_json(Port, "/v1/sessions/refresh", RefreshBody),
    {200, #{<<"data">> := RefreshData}} =
        post_json(Port, "/v1/sessions/refresh", RefreshBody),
    LogoutBody = json:encode(#{command_id => unique_id("http-logout"),
        refresh_token => maps:get(<<"refresh_token">>, RefreshData)}),
    {200, #{<<"data">> := LogoutData}} =
        delete_json(Port, "/v1/sessions/current", LogoutBody),
    {200, #{<<"data">> := LogoutData}} =
        delete_json(Port, "/v1/sessions/current", LogoutBody),
    ok = websocket_network_map_view(Port, AccessToken, RegisteredPlayerId),
    ok = websocket_callback_auth(AccessToken, RegisteredPlayerId),
    {ok, _Columns, [[AccountId]]} = slg_store_api:query(
        <<"SELECT id FROM accounts WHERE account_name = ?">>, [AccountName]),
    #{<<"correlation_id">> := RegistrationCorrelation} = RegisterJson,
    {ok, _OutboxColumns, [[RegistrationCorrelation]]} = slg_store_api:query(
        <<"SELECT correlation_id FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.registered'">>, [AccountId]),
    cleanup(AccountId, CommandId),
    ok.

%% 真实 TCP -> Cowboy -> WebSocket 二进制 Protobuf E2E。客户端帧必须 masked；
%% 此路径不直接调用 handler callback，因此同时验证 upgrade、帧解析和异步回传。
-spec websocket_network_map_view(inet:port_number(), binary(), pos_integer()) -> ok.
websocket_network_map_view(Port, AccessToken, ExpectedPlayerId) ->
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port,
        [binary, {active, false}, {packet, raw}], 5000),
    try
        Key = base64:encode(crypto:strong_rand_bytes(16)),
        Upgrade = ["GET /v1/game/ws HTTP/1.1\r\n",
            "Host: 127.0.0.1\r\n", "Upgrade: websocket\r\n",
            "Connection: Upgrade\r\n", "Sec-WebSocket-Version: 13\r\n",
            "Sec-WebSocket-Key: ", Key, "\r\n\r\n"],
        ok = gen_tcp:send(Socket, Upgrade),
        {ok, UpgradeResponse} = recv_http_headers(Socket, <<>>),
        true = binary:match(UpgradeResponse, <<"HTTP/1.1 101">>) =/= nomatch,
        {ok, AuthPayload} = slg_protocol_api:encode_payload(ws_auth_request,
            #{access_token => AccessToken}),
        {ok, AuthEnvelope} = slg_protocol_api:encode_envelope(#{
            message_type => slg_protocol_api:message_type(ws_auth_request),
            correlation_id => <<"network-ws-auth">>, payload => AuthPayload}),
        ok = send_masked_binary_frame(Socket, AuthEnvelope),
        {ok, AuthResponse} = recv_binary_frame(Socket),
        {ok, AuthResponseEnvelope} = slg_protocol_api:decode_envelope(AuthResponse),
        {ok, #{authenticated := true, player_id := ExpectedPlayerId}} =
            slg_protocol_api:decode_payload(ws_auth_response,
                maps:get(payload, AuthResponseEnvelope)),
        {ok, MapPayload} = slg_protocol_api:encode_payload(get_map_view_request,
            #{world_id => 1, center_x => 2, center_y => 2, radius => 1}),
        {ok, MapEnvelope} = slg_protocol_api:encode_envelope(#{
            message_type => slg_protocol_api:message_type(get_map_view_request),
            correlation_id => <<"network-map-correlation">>,
            command_id => <<"network-map-command">>, actor_id => ExpectedPlayerId,
            payload => MapPayload}),
        ok = send_masked_binary_frame(Socket, MapEnvelope),
        {ok, MapResponse} = recv_binary_frame(Socket),
        {ok, MapResponseEnvelope} = slg_protocol_api:decode_envelope(MapResponse),
        <<"network-map-correlation">> = maps:get(correlation_id, MapResponseEnvelope),
        {ok, #{world_id := 1, tiles := Tiles}} = slg_protocol_api:decode_payload(
            get_map_view_response, maps:get(payload, MapResponseEnvelope)),
        9 = length(Tiles)
    after
        gen_tcp:close(Socket)
    end,
    ok.

-spec recv_http_headers(port(), binary()) -> {ok, binary()} | {error, term()}.
recv_http_headers(Socket, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            case gen_tcp:recv(Socket, 0, 5000) of
                {ok, Data} -> recv_http_headers(Socket, <<Acc/binary, Data/binary>>);
                Error -> Error
            end;
        _ -> {ok, Acc}
    end.

-spec send_masked_binary_frame(port(), binary()) -> ok | {error, term()}.
send_masked_binary_frame(Socket, Payload) ->
    Mask = crypto:strong_rand_bytes(4),
    Length = byte_size(Payload),
    Header = case Length of
        N when N < 126 -> <<16#82, 1:1, N:7>>;
        N when N =< 16#ffff -> <<16#82, 1:1, 126:7, N:16/unsigned-big>>;
        N -> <<16#82, 1:1, 127:7, N:64/unsigned-big>>
    end,
    gen_tcp:send(Socket, [Header, Mask, mask_payload(Payload, Mask)]).

-spec mask_payload(binary(), binary()) -> binary().
mask_payload(Payload, <<M0, M1, M2, M3>>) ->
    MaskTuple = {M0, M1, M2, M3},
    list_to_binary([Byte bxor element((Index rem 4) + 1, MaskTuple)
        || {Byte, Index} <- lists:zip(binary_to_list(Payload),
            lists:seq(0, byte_size(Payload) - 1))]).

-spec recv_binary_frame(port()) -> {ok, binary()} | {error, term()}.
recv_binary_frame(Socket) ->
    case gen_tcp:recv(Socket, 2, 5000) of
        {ok, <<1:1, 0:3, 2:4, Masked:1, Length0:7>>} ->
            case recv_frame_length(Socket, Length0) of
                {ok, Length} -> recv_frame_payload(Socket, Masked, Length);
                Error -> Error
            end;
        {ok, Header} -> {error, {unexpected_websocket_header, Header}};
        Error -> Error
    end.

-spec recv_frame_length(port(), non_neg_integer()) -> {ok, non_neg_integer()} | {error, term()}.
recv_frame_length(_Socket, Length) when Length < 126 -> {ok, Length};
recv_frame_length(Socket, 126) ->
    case gen_tcp:recv(Socket, 2, 5000) of
        {ok, <<Length:16/unsigned-big>>} -> {ok, Length};
        Error -> Error
    end;
recv_frame_length(Socket, 127) ->
    case gen_tcp:recv(Socket, 8, 5000) of
        {ok, <<Length:64/unsigned-big>>} -> {ok, Length};
        Error -> Error
    end.

-spec recv_frame_payload(port(), 0 | 1, non_neg_integer()) ->
    {ok, binary()} | {error, term()}.
recv_frame_payload(Socket, 0, Length) -> gen_tcp:recv(Socket, Length, 5000);
recv_frame_payload(Socket, 1, Length) ->
    case {gen_tcp:recv(Socket, 4, 5000), gen_tcp:recv(Socket, Length, 5000)} of
        {{ok, Mask}, {ok, Payload}} -> {ok, mask_payload(Payload, Mask)};
        {Error, _} -> Error
    end.

-spec websocket_callback_auth(binary(), pos_integer()) -> ok.
websocket_callback_auth(AccessToken, ExpectedPlayerId) ->
    Parent = self(),
    {FirstConnection, FirstMonitor} = spawn_monitor(fun() ->
        first_websocket_connection(Parent, AccessToken, ExpectedPlayerId)
    end),
    receive
        {first_websocket_ready, FirstConnection} -> ok
    after 5000 -> ct:fail(first_websocket_auth_timeout)
    end,
    OldPlayerPid = global:whereis_name({slg_player, ExpectedPlayerId}),
    true = is_pid(OldPlayerPid),
    exit(OldPlayerPid, kill),
    {ok, _RecoveredPid} = wait_for_recovered_player(ExpectedPlayerId, OldPlayerPid, 5000),
    {ok, AuthPayload} = slg_protocol_api:encode_payload(ws_auth_request,
        #{access_token => AccessToken}),
    {ok, Envelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(ws_auth_request),
        correlation_id => <<"ws-auth-correlation">>, payload => AuthPayload}),
    {[], State0} = slg_gateway_ws_handler:websocket_init(
        #{authenticated => false, account_id => 0, player_id => 0, auth_timer => undefined}),
    {[{binary, Response}], State1 = #{authenticated := true, account_id := AccountId,
        player_id := ExpectedPlayerId}} =
        slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
    true = AccountId > 0,
    {ok, ResponseEnvelope} = slg_protocol_api:decode_envelope(Response),
    {ok, #{authenticated := true, account_id := AccountId, player_id := ExpectedPlayerId}} =
        slg_protocol_api:decode_payload(ws_auth_response, maps:get(payload, ResponseEnvelope)),
    receive
        {first_websocket_replaced, FirstConnection, ReplacedFrame} ->
            {ok, ReplacedEnvelope} = slg_protocol_api:decode_envelope(ReplacedFrame),
            <<"session.replaced.v1">> = maps:get(message_type, ReplacedEnvelope),
            ReplacedCorrelation = maps:get(correlation_id, ReplacedEnvelope),
            true = is_binary(ReplacedCorrelation) andalso byte_size(ReplacedCorrelation) > 0,
            {ok, #{player_id := ExpectedPlayerId}} = slg_protocol_api:decode_payload(
                session_replaced, maps:get(payload, ReplacedEnvelope))
    after 5000 -> ct:fail(first_websocket_not_replaced)
    end,
    {ok, SnapshotPayload} = slg_protocol_api:encode_payload(get_player_snapshot_request, #{}),
    {ok, SnapshotEnvelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(get_player_snapshot_request),
        correlation_id => <<"snapshot-correlation">>, command_id => <<"snapshot-command-1">>,
        actor_id => ExpectedPlayerId, payload => SnapshotPayload}),
    {[{binary, SnapshotResponse}], State1} =
        slg_gateway_ws_handler:websocket_handle({binary, SnapshotEnvelope}, State1),
    {ok, SnapshotResponseEnvelope} = slg_protocol_api:decode_envelope(SnapshotResponse),
    {ok, #{player_id := ExpectedPlayerId, world_id := WorldId,
        city_x := CityX, city_y := CityY, resources := Resources,
        buildings := Buildings, troops := Troops}} = slg_protocol_api:decode_payload(
            player_snapshot_response, maps:get(payload, SnapshotResponseEnvelope)),
    4 = length(Resources),
    5 = length(Buildings),
    1 = length(Troops),
    {ok, MapPayload} = slg_protocol_api:encode_payload(get_map_view_request,
        #{world_id => WorldId, center_x => CityX, center_y => CityY, radius => 2}),
    {ok, MapEnvelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(get_map_view_request),
        correlation_id => <<"map-correlation">>, command_id => <<"map-command-0001">>,
        actor_id => ExpectedPlayerId, payload => MapPayload}),
    {[], StateWithPendingMap} =
        slg_gateway_ws_handler:websocket_handle({binary, MapEnvelope}, State1),
    MapResult = receive
        Message = {world_view_result, <<"map-command-0001">>, _} -> Message
    after 2000 -> ct:fail(map_view_async_timeout)
    end,
    {[{binary, MapResponse}], StateAfterMap} =
        slg_gateway_ws_handler:websocket_info(MapResult, StateWithPendingMap),
    {ok, MapResponseEnvelope} = slg_protocol_api:decode_envelope(MapResponse),
    {ok, #{world_id := WorldId, tiles := MapTiles}} = slg_protocol_api:decode_payload(
        get_map_view_response, maps:get(payload, MapResponseEnvelope)),
    true = length(MapTiles) >= 9,
    ok = assert_fenced_snapshot_is_retryable(ExpectedPlayerId, StateAfterMap),
    ok = slg_gateway_ws_handler:terminate(normal, #{}, StateAfterMap),
    receive
        {'DOWN', FirstMonitor, process, FirstConnection, normal} -> ok;
        {'DOWN', FirstMonitor, process, FirstConnection, Reason} ->
            ct:fail({first_websocket_failed, Reason})
    after 5000 -> ct:fail(first_websocket_did_not_stop)
    end,
    ok.

-spec assert_fenced_snapshot_is_retryable(pos_integer(), map()) -> ok.
assert_fenced_snapshot_is_retryable(PlayerId, State) ->
    PlayerPid = global:whereis_name({slg_player, PlayerId}),
    true = is_pid(PlayerPid),
    Monitor = erlang:monitor(process, PlayerPid),
    ok = slg_store_api:query(<<"UPDATE player_leases SET lease_until = "
        "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE player_id = ?">>, [PlayerId]),
    {ok, _NewEpoch} = slg_player_repository:acquire_lease(PlayerId,
        unique_id("partition-owner"), 30),
    PlayerPid ! renew_lease,
    receive
        {'DOWN', Monitor, process, PlayerPid, _Reason} -> ok
    after 5000 -> ct:fail(fenced_player_did_not_stop)
    end,
    {ok, RequestPayload} = slg_protocol_api:encode_payload(get_player_snapshot_request, #{}),
    {ok, RequestEnvelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(get_player_snapshot_request),
        correlation_id => <<"fenced-snapshot-correlation">>,
        command_id => <<"fenced-snapshot-command">>, actor_id => PlayerId,
        payload => RequestPayload}),
    {[{binary, ErrorFrame}], State} =
        slg_gateway_ws_handler:websocket_handle({binary, RequestEnvelope}, State),
    {ok, ErrorEnvelope} = slg_protocol_api:decode_envelope(ErrorFrame),
    {ok, #{error_code := <<"player_lease_held">>, retryable := true}} =
        slg_protocol_api:decode_payload(error_response, maps:get(payload, ErrorEnvelope)),
    ok = slg_store_api:query(<<"DELETE FROM player_leases WHERE player_id = ?">>, [PlayerId]),
    ok.

-spec first_websocket_connection(pid(), binary(), pos_integer()) -> ok.
first_websocket_connection(Parent, AccessToken, ExpectedPlayerId) ->
    {ok, AuthPayload} = slg_protocol_api:encode_payload(ws_auth_request,
        #{access_token => AccessToken}),
    {ok, Envelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(ws_auth_request),
        correlation_id => <<"first-ws-auth-correlation">>, payload => AuthPayload}),
    {[], State0} = slg_gateway_ws_handler:websocket_init(
        #{authenticated => false, account_id => 0, player_id => 0,
            auth_timer => undefined, metrics_counted => false}),
    {[{binary, _Response}], State1 = #{authenticated := true,
        player_id := ExpectedPlayerId}} =
        slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
    Parent ! {first_websocket_ready, self()},
    receive
        Replaced = {slg_session_replaced, ExpectedPlayerId} ->
            {[{binary, Frame}, {close, 1008, <<"session replaced">>}], State1} =
                slg_gateway_ws_handler:websocket_info(Replaced, State1),
            Parent ! {first_websocket_replaced, self(), Frame}
    after 10000 -> ct:fail(session_replaced_message_timeout)
    end,
    ok = slg_gateway_ws_handler:terminate(normal, #{}, State1).

-spec post_json(inet:port_number(), string(), iodata()) -> {integer(), map()}.
post_json(Port, Path, Body) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_Version, Status, _Reason}, _Headers, ResponseBody}} =
        httpc:request(post, {Url, [], "application/json", iolist_to_binary(Body)},
            [{timeout, 15000}], [{body_format, binary}]),
    {Status, json:decode(ResponseBody)}.

-spec delete_json(inet:port_number(), string(), iodata()) -> {integer(), map()}.
delete_json(Port, Path, Body) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_Version, Status, _Reason}, _Headers, ResponseBody}} =
        httpc:request(delete, {Url, [], "application/json", iolist_to_binary(Body)},
            [{timeout, 15000}], [{body_format, binary}]),
    {Status, json:decode(ResponseBody)}.

-spec get_json(inet:port_number(), string()) -> {integer(), map()}.
get_json(Port, Path) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_Version, Status, _Reason}, _Headers, ResponseBody}} =
        httpc:request(get, {Url, []}, [{timeout, 15000}], [{body_format, binary}]),
    {Status, json:decode(ResponseBody)}.

-spec cleanup(pos_integer(), binary()) -> ok.
cleanup(AccountId, CommandId) ->
    {ok, _PlayerColumns, PlayerRows} = slg_store_api:query(
        <<"SELECT id FROM players WHERE account_id = ?">>, [AccountId]),
    lists:foreach(fun([PlayerId]) -> cleanup_player(PlayerId) end, PlayerRows),
    ok = slg_store_api:query(<<"DELETE FROM registration_sagas WHERE account_id = ?">>,
        [AccountId]),
    ok = slg_store_api:query(<<"DELETE FROM outbox_events WHERE aggregate_type = 'player' "
        "AND aggregate_id IN (SELECT id FROM players WHERE account_id = ?)">>, [AccountId]),
    ok = slg_store_api:query(<<"DELETE FROM outbox_events WHERE aggregate_type = 'account' "
        "AND aggregate_id = ?">>, [AccountId]),
    ok = slg_store_api:query(
        <<"DELETE FROM processed_commands WHERE owner_id = ? OR command_id = ?">>,
        [AccountId, CommandId]),
    ok = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]),
    ok.

-spec cleanup_player(pos_integer()) -> ok.
cleanup_player(PlayerId) ->
    %% tasks 不设数据库外键，避免调度器历史记录反向阻塞聚合清理；测试清理必须显式删除。
    ok = slg_store_api:query(<<"DELETE FROM tasks WHERE aggregate_type = 'city_building' "
        "AND aggregate_id IN (SELECT b.id FROM city_buildings b JOIN cities c ON c.id = b.city_id "
        "WHERE c.player_id = ?)">>, [PlayerId]),
    ok = slg_store_api:query(<<"DELETE FROM outbox_events WHERE aggregate_type = 'player' "
        "AND aggregate_id = ?">>, [PlayerId]),
    ok = slg_store_api:query(<<"DELETE FROM troops WHERE player_id = ?">>, [PlayerId]),
    ok = slg_store_api:query(<<"DELETE FROM city_buildings WHERE city_id IN "
        "(SELECT id FROM cities WHERE player_id = ?)">>, [PlayerId]),
    ok = slg_store_api:query(<<"DELETE FROM player_resources WHERE player_id = ?">>,
        [PlayerId]),
    ok = slg_store_api:query(<<"DELETE FROM cities WHERE player_id = ?">>, [PlayerId]),
    ok = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    ok.

-spec resource_amount(binary(), [map()]) -> non_neg_integer().
resource_amount(Type, Resources) ->
    maps:get(amount, hd([Resource || Resource <- Resources,
        maps:get(resource_type, Resource) =:= Type])).

-spec task_succeeded(binary()) -> boolean().
task_succeeded(TaskId) ->
    case slg_store_api:task_state(TaskId) of
        {ok, #{status := succeeded}} -> true;
        _ -> false
    end.

-spec workspace_root() -> file:filename_all().
workspace_root() ->
    %% CT 会切换 cwd，且独立 REBAR_BASE_DIR 会增加目录层级，因此按 marker 回溯。
    find_workspace_root(filename:dirname(code:which(?MODULE))).

-spec find_workspace_root(file:filename_all()) -> file:filename_all().
find_workspace_root(Directory) ->
    case filelib:is_regular(filename:join(Directory, "rebar.config")) of
        true -> Directory;
        false -> find_workspace_root(filename:dirname(Directory))
    end.

-spec assert_initialized_once(pos_integer(), pos_integer()) -> ok.
assert_initialized_once(AccountId, PlayerId) ->
    {ok, _PlayerColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM players WHERE account_id = ?">>, [AccountId]),
    {ok, _CityColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM cities WHERE player_id = ?">>, [PlayerId]),
    {ok, _ResourceColumns, [[4]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM player_resources WHERE player_id = ?">>, [PlayerId]),
    {ok, _BuildingColumns, [[5]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM city_buildings b JOIN cities c ON c.id = b.city_id "
            "WHERE c.player_id = ?">>, [PlayerId]),
    {ok, _TroopColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM troops WHERE player_id = ?">>, [PlayerId]),
    {ok, _EventColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM outbox_events WHERE aggregate_type = 'player' "
            "AND aggregate_id = ? AND event_type = 'player.created'">>, [PlayerId]),
    ok.

-spec session_replacement(pos_integer(), pos_integer()) -> ok.
session_replacement(AccountId, PlayerId) ->
    Parent = self(),
    FirstConnection = spawn(fun() ->
        receive Message -> Parent ! {first_connection, Message} end
    end),
    {ok, #{player_id := PlayerId}} = slg_player_api:attach_account(AccountId, FirstConnection),
    {ok, #{player_id := PlayerId}} = slg_player_api:attach_account(AccountId, self()),
    receive
        {first_connection, {slg_session_replaced, PlayerId}} -> ok
    after 2000 -> ct:fail(session_replacement_not_delivered)
    end,
    ok = slg_player_api:detach(PlayerId, self()).

-spec wait_for_recovered_player(pos_integer(), pid(), non_neg_integer()) ->
    {ok, pid()} | {error, timeout}.
wait_for_recovered_player(_PlayerId, _OldPid, Remaining) when Remaining =< 0 ->
    {error, timeout};
wait_for_recovered_player(PlayerId, OldPid, Remaining) ->
    case global:whereis_name({slg_player, PlayerId}) of
        Pid when is_pid(Pid), Pid =/= OldPid -> {ok, Pid};
        _ ->
            receive after 50 ->
                wait_for_recovered_player(PlayerId, OldPid, Remaining - 50)
            end
    end.

-spec start_resource_lock_holder(pos_integer(), pid()) -> {pid(), reference()}.
start_resource_lock_holder(PlayerId, Parent) ->
    spawn_monitor(fun() ->
        Result = slg_store_api:transaction(fun(Tx) ->
            {ok, _Columns, [_Row]} = slg_store_api:query(Tx,
                <<"SELECT amount FROM player_resources "
                    "WHERE player_id = ? AND resource_type = 'wood' FOR UPDATE">>,
                [PlayerId]),
            Parent ! {resource_lock_held, self()},
            receive
                release_resource_lock -> {ok, released}
            after 5000 -> {error, resource_lock_timeout}
            end
        end),
        case Result of
            {ok, released} -> ok;
            Other -> exit({resource_lock_failed, Other})
        end
    end).

-spec lease_expired(pos_integer()) -> boolean().
lease_expired(PlayerId) ->
    case slg_store_api:query(
            <<"SELECT lease_until <= UTC_TIMESTAMP(6) FROM player_leases "
                "WHERE player_id = ?">>, [PlayerId]) of
        {ok, _Columns, [[1]]} -> true;
        _ -> false
    end.

-spec start_snapshot_caller(atom(), pos_integer(), pid()) -> {pid(), reference()}.
start_snapshot_caller(Tag, PlayerId, Parent) ->
    spawn_monitor(fun() ->
        Parent ! {snapshot_caller_result, Tag, slg_player_api:snapshot(PlayerId)}
    end).

-spec await_snapshot_caller({pid(), reference()}, atom()) -> term().
await_snapshot_caller({Pid, Monitor}, Tag) ->
    Result = receive
        {snapshot_caller_result, Tag, Value} -> Value
    after 5000 -> ct:fail({snapshot_caller_timeout, Tag})
    end,
    receive
        {'DOWN', Monitor, process, Pid, normal} -> Result;
        {'DOWN', Monitor, process, Pid, Reason} ->
            ct:fail({snapshot_caller_failed, Tag, Reason})
    after 5000 -> ct:fail({snapshot_caller_did_not_stop, Tag})
    end.

-spec stop_player(pos_integer()) -> ok.
stop_player(PlayerId) ->
    case global:whereis_name({slg_player, PlayerId}) of
        Pid when is_pid(Pid) ->
            Monitor = erlang:monitor(process, Pid),
            exit(Pid, shutdown),
            receive
                {'DOWN', Monitor, process, Pid, _Reason} -> ok
            after 5000 -> ct:fail({player_stop_timeout, PlayerId})
            end;
        undefined -> ok
    end.

-spec restore_env(atom(), atom(), undefined | {ok, term()}) -> ok.
restore_env(Application, Key, undefined) -> application:unset_env(Application, Key);
restore_env(Application, Key, {ok, Value}) -> application:set_env(Application, Key, Value).

-spec unique_account(string()) -> {binary(), binary()}.
unique_account(Prefix) ->
    Unique = integer_to_binary(erlang:unique_integer([positive])),
    {iolist_to_binary([Prefix, $_, Unique]), iolist_to_binary([Prefix, $-, Unique, "-command"])}.

-spec unique_id(string()) -> binary().
unique_id(Prefix) ->
    Unique = integer_to_binary(erlang:unique_integer([positive])),
    iolist_to_binary([Prefix, $-, Unique]).

-spec ensure_loaded(atom()) -> ok.
ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

-spec storage_ready() -> boolean().
storage_ready() ->
    Health = slg_store_pool:health(),
    maps:get(mysql_connections, Health, 0) =:= slg_store_config:mysql_pool_size() andalso
        maps:get(redis_connections, Health, 0) =:= slg_store_config:redis_pool_size().

-spec wait_until(fun(() -> boolean()), non_neg_integer()) -> ok | {error, timeout}.
wait_until(_Predicate, Remaining) when Remaining =< 0 -> {error, timeout};
wait_until(Predicate, Remaining) ->
    case Predicate() of
        true -> ok;
        false ->
            receive after 100 -> wait_until(Predicate, Remaining - 100) end
    end.
