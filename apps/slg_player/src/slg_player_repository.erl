-module(slg_player_repository).
-behaviour(slg_player_io).

%% @doc 角色、城市和注册 Saga 的 MySQL 权威仓储。
%% 出生地预留与完整角色聚合初始化分别提交，任一步响应丢失都可从 Saga 状态安全重放。

-export([reserve_birth/1, initialize_registration/1, fail_registration/2, registration/1,
    find_player_id_by_account/1, load_snapshot/1, settle_resources/4,
    acquire_lease/3, acquire_session_lease/4, renew_lease/4, release_lease/3]).

-spec reserve_birth(binary()) -> {ok, atom()} | {error, map()}.
reserve_birth(RegistrationId) ->
    normalize_transaction(slg_store_api:transaction(fun(Tx) ->
        reserve_birth_tx(Tx, RegistrationId)
    end), reserve_birth_failed).

-spec initialize_registration(binary()) -> {ok, pos_integer()} | {error, map()}.
initialize_registration(RegistrationId) ->
    normalize_transaction(slg_store_api:transaction(fun(Tx) ->
        initialize_registration_tx(Tx, RegistrationId)
    end), player_initialization_failed).

%% @doc 将不可重试的 Saga 错误原子地保存为终态，响应丢失后仍可由状态接口恢复事实。
-spec fail_registration(binary(), atom()) -> {ok, failed | completed} | {error, map()}.
fail_registration(RegistrationId, ErrorCode) ->
    normalize_transaction(slg_store_api:transaction(fun(Tx) ->
        fail_registration_tx(Tx, RegistrationId, atom_to_binary(ErrorCode))
    end), registration_failure_persist_failed).

-spec registration(binary()) -> {ok, not_found | map()} | {error, map()}.
registration(RegistrationId) ->
    Sql = <<"SELECT registration_id, account_id, world_id, player_name, status, "
        "spawn_x, spawn_y, player_id, last_error_code "
        "FROM registration_sagas WHERE registration_id = ? LIMIT 1">>,
    case slg_store_api:query(Sql, [RegistrationId]) of
        {ok, _Columns, []} -> {ok, not_found};
        {ok, _Columns, [Row]} -> {ok, registration_map(Row)};
        {error, Reason} -> {error, slg_player_error:from_store(Reason)};
        _ -> {error, slg_player_error:new(internal, registration_lookup_failed)}
    end.

-spec find_player_id_by_account(pos_integer()) -> {ok, not_found | pos_integer()} |
    {error, map()}.
find_player_id_by_account(AccountId) ->
    Sql = <<"SELECT id FROM players WHERE account_id = ? AND status = 1 "
        "ORDER BY world_id LIMIT 1">>,
    case slg_store_api:query(Sql, [AccountId]) of
        {ok, _Columns, []} -> {ok, not_found};
        {ok, _Columns, [[PlayerId]]} -> {ok, PlayerId};
        {error, Reason} -> {error, slg_player_error:from_store(Reason)};
        _ -> {error, slg_player_error:new(internal, player_lookup_failed)}
    end.

-spec load_snapshot(pos_integer()) -> {ok, map()} | {error, map()}.
load_snapshot(PlayerId) ->
    case slg_store_api:transaction(fun(Tx) -> load_snapshot_tx(Tx, PlayerId) end) of
        {ok, Snapshot} when is_map(Snapshot) -> {ok, Snapshot};
        {error, #{code := _} = Error} -> {error, Error};
        {error, StoreError} when is_map(StoreError) ->
            {error, slg_player_error:from_store(StoreError)};
        _ -> {error, slg_player_error:new(internal, player_snapshot_failed)}
    end.

%% @doc 在同一事务中先校验玩家 lease epoch，再锁定并惰性结算全部资源。
%% 进程缓存只能在本函数提交成功后替换，MySQL 始终是资源权威。
-spec settle_resources(pos_integer(), binary(), pos_integer(), non_neg_integer()) ->
    {ok, [map()]} | {error, map()}.
settle_resources(PlayerId, OwnerId, Epoch, NowSeconds) ->
    normalize_transaction(slg_store_api:transaction(fun(Tx) ->
        case validate_write_lease(Tx, PlayerId, OwnerId, Epoch) of
            ok ->
                case settle_resources_tx(Tx, PlayerId, NowSeconds) of
                    {ok, Resources} ->
                        %% lease 行从首次校验起始终持锁，接管者无法并发改 epoch；末尾再次使用
                        %% MySQL 时钟校验有效期，防止事务在等待资源锁期间越过 lease_until 后提交。
                        case validate_write_lease(Tx, PlayerId, OwnerId, Epoch) of
                            ok -> {ok, Resources};
                            {error, Reason} -> {error, Reason}
                        end;
                    {error, Reason} -> {error, Reason}
                end;
            {error, Reason} -> {error, Reason}
        end
    end), resource_settlement_failed).

-spec validate_write_lease(slg_store_api:tx(), pos_integer(), binary(), pos_integer()) ->
    ok | {error, term()}.
validate_write_lease(Tx, PlayerId, OwnerId, Epoch) ->
    Sql = <<"SELECT owner_instance_id, epoch, lease_until > UTC_TIMESTAMP(6) "
        "FROM player_leases WHERE player_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [PlayerId]) of
        {ok, _Columns, [[StoredOwner, Epoch, 1]]} ->
            case to_binary(StoredOwner) =:= OwnerId of
                true -> ok;
                false -> lease_lost()
            end;
        {ok, _Columns, [_]} -> lease_lost();
        {ok, _Columns, []} -> lease_lost();
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, invalid_player_lease)}
    end.

-spec settle_resources_tx(slg_store_api:tx(), pos_integer(), non_neg_integer()) ->
    {ok, [map()]} | {error, term()}.
settle_resources_tx(Tx, PlayerId, NowSeconds) ->
    Sql = <<"SELECT resource_type, amount, capacity, rate_per_second, version, "
        "GREATEST(0, TIMESTAMPDIFF(SECOND, last_settled_at, FROM_UNIXTIME(?))) "
        "FROM player_resources WHERE player_id = ? ORDER BY resource_type FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [NowSeconds, PlayerId]) of
        {ok, _Columns, []} ->
            {error, slg_player_error:new(internal, player_resources_missing)};
        {ok, _Columns, Rows} -> settle_resource_rows(Tx, PlayerId, Rows, []);
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, invalid_player_resources)}
    end.

-spec settle_resource_rows(slg_store_api:tx(), pos_integer(), [[term()]], [map()]) ->
    {ok, [map()]} | {error, term()}.
settle_resource_rows(_Tx, _PlayerId, [], Acc) -> {ok, lists:reverse(Acc)};
settle_resource_rows(Tx, PlayerId,
        [[Type0, Amount, Capacity, Rate, Version, Elapsed] | Rest], Acc) ->
    Type = to_binary(Type0),
    Resource = #{resource_type => Type, amount => Amount, capacity => Capacity,
        rate_per_second => Rate, version => Version},
    case slg_player_resource:settle(Resource, Elapsed) of
        {ok, Settled} when Elapsed > 0 ->
            case persist_settled_resource(Tx, PlayerId, Settled, Elapsed) of
                ok -> settle_resource_rows(Tx, PlayerId, Rest,
                    [Settled#{version := Version + 1} | Acc]);
                {error, Reason} -> {error, Reason}
            end;
        {ok, Settled} -> settle_resource_rows(Tx, PlayerId, Rest, [Settled | Acc]);
        {error, invalid_resource} ->
            {error, slg_player_error:new(internal, invalid_player_resource)}
    end;
settle_resource_rows(_Tx, _PlayerId, _Rows, _Acc) ->
    {error, slg_player_error:new(internal, invalid_player_resources)}.

-spec persist_settled_resource(slg_store_api:tx(), pos_integer(), map(), pos_integer()) ->
    ok | {error, term()}.
persist_settled_resource(Tx, PlayerId,
        #{resource_type := Type, amount := Amount, version := Version}, Elapsed) ->
    %% 只推进完整秒数，保留 DATETIME(6) 的小数余量，避免高频读取吞掉不足一秒的产出。
    Sql = <<"UPDATE player_resources SET amount = ?, "
        "last_settled_at = TIMESTAMPADD(SECOND, ?, last_settled_at), "
        "version = version + 1 WHERE player_id = ? AND resource_type = ? AND version = ?">>,
    case slg_store_api:query(Tx, Sql, [Amount, Elapsed, PlayerId, Type, Version]) of
        ok -> ok;
        {error, Reason} -> {error, Reason}
    end.

%% @doc 通过行锁获取/接管租约；只有到期接管才递增 epoch，同一 owner 的恢复保留 epoch。
-spec acquire_lease(pos_integer(), binary(), pos_integer()) ->
    {ok, pos_integer()} | {error, map()}.
acquire_lease(PlayerId, OwnerId, DurationSeconds) ->
    normalize_transaction(slg_store_api:transaction(fun(Tx) ->
        acquire_lease_tx(Tx, PlayerId, undefined, OwnerId, DurationSeconds)
    end), player_lease_acquire_failed).

%% @doc 玩家进程恢复使用进程级 owner incarnation。同一 BEAM 实例可立即接管，但必须递增
%% epoch；旧 worker 即使迟到，也无法再通过 owner/epoch 双重 fencing。
-spec acquire_session_lease(pos_integer(), binary(), binary(), pos_integer()) ->
    {ok, pos_integer()} | {error, map()}.
acquire_session_lease(PlayerId, OwnerInstanceId, OwnerId, DurationSeconds) ->
    normalize_transaction(slg_store_api:transaction(fun(Tx) ->
        acquire_lease_tx(Tx, PlayerId, OwnerInstanceId, OwnerId, DurationSeconds)
    end), player_lease_acquire_failed).

%% @doc 续租同时校验 owner、epoch 和数据库时钟下的有效期，旧 owner 永远不能复活旧 epoch。
-spec renew_lease(pos_integer(), binary(), pos_integer(), pos_integer()) ->
    {ok, pos_integer()} | {error, map()}.
renew_lease(PlayerId, OwnerId, Epoch, DurationSeconds) ->
    normalize_transaction(slg_store_api:transaction(fun(Tx) ->
        renew_lease_tx(Tx, PlayerId, OwnerId, Epoch, DurationSeconds)
    end), player_lease_renew_failed).

-spec release_lease(pos_integer(), binary(), pos_integer()) -> ok.
release_lease(PlayerId, OwnerId, Epoch) ->
    Sql = <<"UPDATE player_leases SET lease_until = UTC_TIMESTAMP(6), version = version + 1 "
        "WHERE player_id = ? AND owner_instance_id = ? AND epoch = ?">>,
    _ = slg_store_api:query(Sql, [PlayerId, OwnerId, Epoch]),
    ok.

-spec acquire_lease_tx(slg_store_api:tx(), pos_integer(), undefined | binary(), binary(),
    pos_integer()) ->
    {ok, pos_integer()} | {error, term()}.
acquire_lease_tx(Tx, PlayerId, OwnerInstanceId, OwnerId, DurationSeconds) ->
    Select = <<"SELECT owner_instance_id, epoch, lease_until > UTC_TIMESTAMP(6) "
        "FROM player_leases WHERE player_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Select, [PlayerId]) of
        {ok, _Columns, []} -> insert_lease(Tx, PlayerId, OwnerId, DurationSeconds);
        {ok, _Columns, [[StoredOwner, Epoch, 1]]} ->
            StoredOwnerId = to_binary(StoredOwner),
            case {StoredOwnerId =:= OwnerId,
                    same_owner_instance(StoredOwnerId, OwnerInstanceId)} of
                {true, _} -> extend_lease(Tx, PlayerId, OwnerId, Epoch, DurationSeconds);
                {false, true} ->
                    take_over_lease(Tx, PlayerId, OwnerId, Epoch + 1, DurationSeconds);
                {false, false} ->
                    {error, slg_player_error:new(not_owner, player_lease_held, true)}
            end;
        {ok, _Columns, [[_StoredOwner, Epoch, 0]]} ->
            take_over_lease(Tx, PlayerId, OwnerId, Epoch + 1, DurationSeconds);
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, invalid_player_lease)}
    end.

-spec same_owner_instance(binary(), undefined | binary()) -> boolean().
same_owner_instance(_StoredOwnerId, undefined) -> false;
same_owner_instance(StoredOwnerId, OwnerInstanceId) ->
    Prefix = <<OwnerInstanceId/binary, $:>>,
    StoredOwnerId =:= OwnerInstanceId orelse
        binary:match(StoredOwnerId, Prefix) =:= {0, byte_size(Prefix)}.

-spec renew_lease_tx(slg_store_api:tx(), pos_integer(), binary(), pos_integer(),
    pos_integer()) -> {ok, pos_integer()} | {error, term()}.
renew_lease_tx(Tx, PlayerId, OwnerId, Epoch, DurationSeconds) ->
    Select = <<"SELECT owner_instance_id, epoch, lease_until > UTC_TIMESTAMP(6) "
        "FROM player_leases WHERE player_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Select, [PlayerId]) of
        {ok, _Columns, [[StoredOwner, Epoch, 1]]} ->
            case to_binary(StoredOwner) =:= OwnerId of
                true -> extend_lease(Tx, PlayerId, OwnerId, Epoch, DurationSeconds);
                false -> lease_lost()
            end;
        {ok, _Columns, [_]} -> lease_lost();
        {ok, _Columns, []} -> lease_lost();
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, invalid_player_lease)}
    end.

-spec insert_lease(slg_store_api:tx(), pos_integer(), binary(), pos_integer()) ->
    {ok, pos_integer()} | {error, term()}.
insert_lease(Tx, PlayerId, OwnerId, DurationSeconds) ->
    Sql = <<"INSERT INTO player_leases (player_id, owner_instance_id, epoch, lease_until) "
        "VALUES (?, ?, 1, TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)))">>,
    case slg_store_api:query(Tx, Sql, [PlayerId, OwnerId, DurationSeconds]) of
        ok -> {ok, 1};
        {error, Reason} -> {error, Reason}
    end.

-spec extend_lease(slg_store_api:tx(), pos_integer(), binary(), pos_integer(), pos_integer()) ->
    {ok, pos_integer()} | {error, term()}.
extend_lease(Tx, PlayerId, OwnerId, Epoch, DurationSeconds) ->
    Sql = <<"UPDATE player_leases SET lease_until = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), "
        "version = version + 1 WHERE player_id = ? AND owner_instance_id = ? AND epoch = ?">>,
    case slg_store_api:query(Tx, Sql, [DurationSeconds, PlayerId, OwnerId, Epoch]) of
        ok -> {ok, Epoch};
        {error, Reason} -> {error, Reason}
    end.

-spec take_over_lease(slg_store_api:tx(), pos_integer(), binary(), pos_integer(),
    pos_integer()) -> {ok, pos_integer()} | {error, term()}.
take_over_lease(Tx, PlayerId, OwnerId, Epoch, DurationSeconds) ->
    Sql = <<"UPDATE player_leases SET owner_instance_id = ?, epoch = ?, "
        "lease_until = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), version = version + 1 "
        "WHERE player_id = ?">>,
    case slg_store_api:query(Tx, Sql, [OwnerId, Epoch, DurationSeconds, PlayerId]) of
        ok -> {ok, Epoch};
        {error, Reason} -> {error, Reason}
    end.

-spec lease_lost() -> {error, map()}.
lease_lost() -> {error, slg_player_error:new(not_owner, player_lease_lost, true)}.

-spec fail_registration_tx(slg_store_api:tx(), binary(), binary()) ->
    {ok, failed | completed} | {error, term()}.
fail_registration_tx(Tx, RegistrationId, ErrorCode) ->
    Select = <<"SELECT status FROM registration_sagas WHERE registration_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Select, [RegistrationId]) of
        {ok, _Columns, [[<<"account_created">>]]} ->
            persist_registration_failure(Tx, RegistrationId, ErrorCode);
        {ok, _Columns, [[<<"birth_reserved">>]]} ->
            persist_registration_failure(Tx, RegistrationId, ErrorCode);
        {ok, _Columns, [[<<"failed">>]]} -> {ok, failed};
        {ok, _Columns, [[<<"completed">>]]} -> {ok, completed};
        {ok, _Columns, []} ->
            {error, slg_player_error:new(validation, registration_not_found)};
        {ok, _Columns, [_]} ->
            {error, slg_player_error:new(conflict, invalid_registration_state)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, registration_lookup_failed)}
    end.

-spec persist_registration_failure(slg_store_api:tx(), binary(), binary()) ->
    {ok, failed} | {error, term()}.
persist_registration_failure(Tx, RegistrationId, ErrorCode) ->
    Sql = <<"UPDATE registration_sagas SET status = 'failed', last_error_code = ?, "
        "version = version + 1 WHERE registration_id = ? "
        "AND status IN ('account_created', 'birth_reserved')">>,
    case slg_store_api:query(Tx, Sql, [ErrorCode, RegistrationId]) of
        ok -> {ok, failed};
        {error, Reason} -> {error, Reason}
    end.

-spec reserve_birth_tx(slg_store_api:tx(), binary()) -> {ok, atom()} | {error, term()}.
reserve_birth_tx(Tx, RegistrationId) ->
    Sql = <<"SELECT account_id, world_id, status FROM registration_sagas "
        "WHERE registration_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [RegistrationId]) of
        {ok, _Columns, [[AccountId, WorldId, <<"account_created">>]]} ->
            World = slg_player_config:world(),
            case WorldId =:= maps:get(world_id, World) andalso
                    slg_player_spawn:coordinate(AccountId, World) of
                {ok, {X, Y}} ->
                    Update = <<"UPDATE registration_sagas SET status = 'birth_reserved', "
                        "spawn_x = ?, spawn_y = ?, version = version + 1 "
                        "WHERE registration_id = ? AND status = 'account_created'">>,
                    case slg_store_api:query(Tx, Update, [X, Y, RegistrationId]) of
                        ok -> {ok, birth_reserved};
                        {error, Reason} -> {error, Reason}
                    end;
                false -> {error, slg_player_error:new(internal, registration_world_mismatch)};
                {error, world_full} -> {error, slg_player_error:new(conflict, world_full)}
            end;
        {ok, _Columns, [[_AccountId, _WorldId, <<"birth_reserved">>]]} ->
            {ok, birth_reserved};
        {ok, _Columns, [[_AccountId, _WorldId, <<"completed">>]]} -> {ok, completed};
        {ok, _Columns, []} -> {error, slg_player_error:new(validation, registration_not_found)};
        {ok, _Columns, [_]} -> {error, slg_player_error:new(conflict, invalid_registration_state)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, registration_lookup_failed)}
    end.

-spec initialize_registration_tx(slg_store_api:tx(), binary()) ->
    {ok, pos_integer()} | {error, term()}.
initialize_registration_tx(Tx, RegistrationId) ->
    Sql = <<"SELECT account_id, world_id, player_name, player_name_normalized, status, "
        "spawn_x, spawn_y, player_id, correlation_id FROM registration_sagas "
        "WHERE registration_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [RegistrationId]) of
        {ok, _Columns, [[AccountId, WorldId, PlayerName, Normalized,
                <<"birth_reserved">>, X, Y, _PlayerId, CorrelationId]]} ->
            create_player_aggregate(Tx, RegistrationId, AccountId, WorldId,
                to_binary(PlayerName), to_binary(Normalized), X, Y,
                to_binary(CorrelationId));
        {ok, _Columns, [[_AccountId, _WorldId, _PlayerName, _Normalized,
                <<"completed">>, _X, _Y, PlayerId, _CorrelationId]]} when is_integer(PlayerId) ->
            {ok, PlayerId};
        {ok, _Columns, []} -> {error, slg_player_error:new(validation, registration_not_found)};
        {ok, _Columns, [_]} -> {error, slg_player_error:new(conflict, invalid_registration_state)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, registration_lookup_failed)}
    end.

-spec create_player_aggregate(slg_store_api:tx(), binary(), pos_integer(), pos_integer(),
    binary(), binary(), non_neg_integer(), non_neg_integer(), binary()) ->
    {ok, pos_integer()} | {error, term()}.
create_player_aggregate(Tx, RegistrationId, AccountId, WorldId, PlayerName, Normalized,
        X, Y, CorrelationId) ->
    Insert = <<"INSERT INTO players "
        "(account_id, world_id, player_name, player_name_normalized) VALUES (?, ?, ?, ?)">>,
    case slg_store_api:query(Tx, Insert, [AccountId, WorldId, PlayerName, Normalized]) of
        ok -> with_last_insert_id(Tx, fun(PlayerId) ->
            create_city(Tx, RegistrationId, PlayerId, AccountId, WorldId,
                PlayerName, X, Y, CorrelationId)
        end);
        {error, Reason} -> {error, Reason}
    end.

-spec create_city(slg_store_api:tx(), binary(), pos_integer(), pos_integer(), pos_integer(),
    binary(), non_neg_integer(), non_neg_integer(), binary()) ->
    {ok, pos_integer()} | {error, term()}.
create_city(Tx, RegistrationId, PlayerId, AccountId, WorldId, PlayerName, X, Y,
        CorrelationId) ->
    CityName = slg_player_config:initial_city_name(),
    Sql = <<"INSERT INTO cities (player_id, world_id, city_name, x, y) "
        "VALUES (?, ?, ?, ?, ?)">>,
    case slg_store_api:query(Tx, Sql, [PlayerId, WorldId, CityName, X, Y]) of
        ok -> with_last_insert_id(Tx, fun(CityId) ->
            initialize_children(Tx, RegistrationId, PlayerId, AccountId, CityId,
                WorldId, PlayerName, X, Y, CorrelationId)
        end);
        {error, Reason} -> {error, Reason}
    end.

-spec initialize_children(slg_store_api:tx(), binary(), pos_integer(), pos_integer(),
    pos_integer(), pos_integer(), binary(), non_neg_integer(), non_neg_integer(), binary()) ->
    {ok, pos_integer()} | {error, term()}.
initialize_children(Tx, RegistrationId, PlayerId, AccountId, CityId, WorldId,
        PlayerName, X, Y, CorrelationId) ->
    Steps = [
        fun() -> insert_resources(Tx, PlayerId, slg_player_config:initial_resources()) end,
        fun() -> insert_buildings(Tx, CityId, slg_player_config:initial_buildings()) end,
        fun() -> insert_troop(Tx, PlayerId, CityId) end,
        fun() -> finish_registration(Tx, RegistrationId, PlayerId, AccountId,
            WorldId, PlayerName, X, Y, CorrelationId) end
    ],
    case run_steps(Steps) of
        ok -> {ok, PlayerId};
        {error, Reason} -> {error, Reason}
    end.

-spec insert_resources(slg_store_api:tx(), pos_integer(), [map()]) -> ok | {error, term()}.
insert_resources(_Tx, _PlayerId, []) -> ok;
insert_resources(Tx, PlayerId, [Resource | Rest]) ->
    Sql = <<"INSERT INTO player_resources "
        "(player_id, resource_type, amount, capacity, rate_per_second) "
        "VALUES (?, ?, ?, ?, ?)">>,
    Params = [PlayerId, maps:get(resource_type, Resource), maps:get(amount, Resource),
        maps:get(capacity, Resource), maps:get(rate_per_second, Resource)],
    case slg_store_api:query(Tx, Sql, Params) of
        ok -> insert_resources(Tx, PlayerId, Rest);
        {error, Reason} -> {error, Reason}
    end.

-spec insert_buildings(slg_store_api:tx(), pos_integer(), [map()]) -> ok | {error, term()}.
insert_buildings(_Tx, _CityId, []) -> ok;
insert_buildings(Tx, CityId, [Building | Rest]) ->
    Sql = <<"INSERT INTO city_buildings (city_id, slot_no, building_type, level) "
        "VALUES (?, ?, ?, ?)">>,
    Params = [CityId, maps:get(slot_no, Building), maps:get(building_type, Building),
        maps:get(level, Building)],
    case slg_store_api:query(Tx, Sql, Params) of
        ok -> insert_buildings(Tx, CityId, Rest);
        {error, Reason} -> {error, Reason}
    end.

-spec insert_troop(slg_store_api:tx(), pos_integer(), pos_integer()) -> ok | {error, term()}.
insert_troop(Tx, PlayerId, CityId) ->
    Sql = <<"INSERT INTO troops (player_id, city_id, unit_count) VALUES (?, ?, ?)">>,
    case slg_store_api:query(Tx, Sql,
            [PlayerId, CityId, slg_player_config:initial_troop_units()]) of
        ok -> ok;
        {error, Reason} -> {error, Reason}
    end.

-spec finish_registration(slg_store_api:tx(), binary(), pos_integer(), pos_integer(),
    pos_integer(), binary(), non_neg_integer(), non_neg_integer(), binary()) ->
    ok | {error, term()}.
finish_registration(Tx, RegistrationId, PlayerId, AccountId, WorldId, PlayerName,
        X, Y, CorrelationId) ->
    Update = <<"UPDATE registration_sagas SET status = 'completed', player_id = ?, "
        "version = version + 1, completed_at = UTC_TIMESTAMP(6) "
        "WHERE registration_id = ? AND status = 'birth_reserved'">>,
    case slg_store_api:query(Tx, Update, [PlayerId, RegistrationId]) of
        ok ->
            Event = #{event_id => event_id(), aggregate_type => <<"player">>,
                aggregate_id => PlayerId, event_type => <<"player.created">>,
                correlation_id => CorrelationId,
                payload => #{player_id => PlayerId, account_id => AccountId,
                    world_id => WorldId, player_name => PlayerName, x => X, y => Y},
                payload_version => 1},
            slg_store_api:enqueue_outbox(Tx, Event);
        {error, Reason} -> {error, Reason}
    end.

-spec load_snapshot_tx(slg_store_api:tx(), pos_integer()) -> {ok, map()} | {error, term()}.
load_snapshot_tx(Tx, PlayerId) ->
    Sql = <<"SELECT p.id, p.account_id, p.world_id, p.player_name, p.version, "
        "c.id, c.city_name, c.x, c.y, c.version "
        "FROM players p JOIN cities c ON c.player_id = p.id "
        "WHERE p.id = ? AND p.status = 1 LIMIT 1">>,
    case slg_store_api:query(Tx, Sql, [PlayerId]) of
        {ok, _Columns, [[PlayerId, AccountId, WorldId, PlayerName, PlayerVersion,
                CityId, CityName, X, Y, CityVersion]]} ->
            load_snapshot_children(Tx, #{player_id => PlayerId, account_id => AccountId,
                world_id => WorldId, player_name => to_binary(PlayerName),
                player_version => PlayerVersion, city_id => CityId,
                city_name => to_binary(CityName), city_x => X, city_y => Y,
                city_version => CityVersion});
        {ok, _Columns, []} -> {error, slg_player_error:new(validation, player_not_found)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, invalid_player_snapshot)}
    end.

-spec load_snapshot_children(slg_store_api:tx(), map()) -> {ok, map()} | {error, term()}.
load_snapshot_children(Tx, Snapshot) ->
    PlayerId = maps:get(player_id, Snapshot),
    CityId = maps:get(city_id, Snapshot),
    case {load_resources(Tx, PlayerId), load_buildings(Tx, CityId),
            load_troops(Tx, PlayerId)} of
        {{ok, Resources}, {ok, Buildings}, {ok, Troops}} ->
            {ok, Snapshot#{resources => Resources, buildings => Buildings, troops => Troops}};
        {{error, Reason}, _, _} -> {error, Reason};
        {_, {error, Reason}, _} -> {error, Reason};
        {_, _, {error, Reason}} -> {error, Reason}
    end.

-spec load_resources(slg_store_api:tx(), pos_integer()) -> {ok, [map()]} | {error, term()}.
load_resources(Tx, PlayerId) ->
    Sql = <<"SELECT resource_type, amount, capacity, rate_per_second, version "
        "FROM player_resources WHERE player_id = ? ORDER BY resource_type">>,
    case slg_store_api:query(Tx, Sql, [PlayerId]) of
        {ok, _Columns, Rows} -> {ok, [#{resource_type => to_binary(Type), amount => Amount,
            capacity => Capacity, rate_per_second => Rate, version => Version} ||
            [Type, Amount, Capacity, Rate, Version] <- Rows]};
        {error, Reason} -> {error, Reason}
    end.

-spec load_buildings(slg_store_api:tx(), pos_integer()) -> {ok, [map()]} | {error, term()}.
load_buildings(Tx, CityId) ->
    Sql = <<"SELECT id, slot_no, building_type, level, state, version "
        "FROM city_buildings WHERE city_id = ? ORDER BY slot_no">>,
    case slg_store_api:query(Tx, Sql, [CityId]) of
        {ok, _Columns, Rows} -> {ok, [#{building_id => Id, slot_no => Slot,
            building_type => to_binary(Type), level => Level, state => to_binary(State),
            version => Version} || [Id, Slot, Type, Level, State, Version] <- Rows]};
        {error, Reason} -> {error, Reason}
    end.

-spec load_troops(slg_store_api:tx(), pos_integer()) -> {ok, [map()]} | {error, term()}.
load_troops(Tx, PlayerId) ->
    Sql = <<"SELECT id, troop_no, state, unit_count, version FROM troops "
        "WHERE player_id = ? ORDER BY troop_no">>,
    case slg_store_api:query(Tx, Sql, [PlayerId]) of
        {ok, _Columns, Rows} -> {ok, [#{troop_id => Id, troop_no => TroopNo,
            state => to_binary(State), unit_count => Units, version => Version} ||
            [Id, TroopNo, State, Units, Version] <- Rows]};
        {error, Reason} -> {error, Reason}
    end.

-spec registration_map([term()]) -> map().
registration_map([RegistrationId, AccountId, WorldId, PlayerName, Status,
        SpawnX, SpawnY, PlayerId, ErrorCode]) ->
    Base = #{registration_id => to_binary(RegistrationId), account_id => AccountId,
        world_id => WorldId, player_name => to_binary(PlayerName),
        status => to_status(Status)},
    optional(last_error_code, ErrorCode,
        optional(player_id, PlayerId,
            optional(spawn_y, SpawnY, optional(spawn_x, SpawnX, Base)))).

-spec optional(atom(), term(), map()) -> map().
optional(_Key, null, Map) -> Map;
optional(_Key, undefined, Map) -> Map;
optional(Key, Value, Map) when Key =:= last_error_code -> Map#{Key => to_binary(Value)};
optional(Key, Value, Map) -> Map#{Key => Value}.

-spec to_status(term()) -> account_created | birth_reserved | completed | failed | unknown.
to_status(<<"account_created">>) -> account_created;
to_status(<<"birth_reserved">>) -> birth_reserved;
to_status(<<"completed">>) -> completed;
to_status(<<"failed">>) -> failed;
to_status(_Value) -> unknown.

-spec with_last_insert_id(slg_store_api:tx(), fun((pos_integer()) -> term())) -> term().
with_last_insert_id(Tx, Fun) ->
    case slg_store_api:query(Tx, <<"SELECT LAST_INSERT_ID()">>, []) of
        {ok, _Columns, [[Id]]} when is_integer(Id), Id > 0 -> Fun(Id);
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_player_error:new(internal, generated_id_missing)}
    end.

-spec run_steps([fun(() -> ok | {error, term()})]) -> ok | {error, term()}.
run_steps([]) -> ok;
run_steps([Step | Rest]) ->
    case Step() of
        ok -> run_steps(Rest);
        {error, Reason} -> {error, Reason}
    end.

-spec normalize_transaction(term(), atom()) -> {ok, term()} | {error, map()}.
normalize_transaction({ok, Value}, _Fallback) -> {ok, Value};
normalize_transaction({error, #{code := _} = Error}, _Fallback) -> {error, Error};
normalize_transaction({error, StoreError}, _Fallback) when is_map(StoreError) ->
    {error, slg_player_error:from_store(StoreError)};
normalize_transaction(_Other, Fallback) -> {error, slg_player_error:new(internal, Fallback)}.

-spec event_id() -> binary().
event_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).
