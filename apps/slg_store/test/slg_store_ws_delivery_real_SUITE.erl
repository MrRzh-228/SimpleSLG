-module(slg_store_ws_delivery_real_SUITE).

%% 本 suite 只接受外部预先从已验证 v26 只读基线克隆的专用 schema。
%% 它不会创建、删除或回退数据库，也不会借用默认开发 schema。

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([migration_recovery/1, drifted_migrations_are_rejected/1,
    project_claim_release_and_ack/1, expired_claims_are_fenced/1]).

-spec all() -> [atom()].
all() -> [migration_recovery, drifted_migrations_are_rejected,
    project_claim_release_and_ack, expired_claims_are_fenced].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case {os:getenv("SLG_REAL_DB_TESTS"), os:getenv("SLG_STAGE13_SCHEMA"),
            os:getenv("SLG_MYSQL_DATABASE")} of
        {"true", Schema, Schema} when Schema =/= false, Schema =/= "", Schema =/= "slg" ->
            ok = ensure_loaded(slg_core),
            ok = ensure_loaded(slg_store),
            ok = application:set_env(slg_store, enabled, true),
            ok = application:set_env(slg_store, migration_directory,
                filename:join([workspace_root(), "apps", "slg_store", "priv", "migrations"])),
            {ok, _} = application:ensure_all_started(slg_store),
            ok = wait_until(fun storage_ready/0, 10000),
            {ok, Versions} = applied_versions(),
            ok = ensure_stage13_schema(Versions),
            [{stage13_schema, Schema} | Config];
        {"true", _, _} ->
            {skip, "set identical non-default SLG_STAGE13_SCHEMA and SLG_MYSQL_DATABASE"};
        _ ->
            {skip, "set SLG_REAL_DB_TESTS=true with a dedicated v26 clone"}
    end.

%% 首次运行只允许精确 v26 并实际应用 027/028；修复失败 case 时允许复用同一
%% 已验证 v28 schema，避免为每次重试重建数据库或绕过最终 effect contract。
-spec ensure_stage13_schema([pos_integer()]) -> ok.
ensure_stage13_schema(Versions) ->
    case {Versions =:= lists:seq(1, 26), Versions =:= lists:seq(1, 28)} of
        {true, false} ->
            ok = slg_store_migrator:validate_baseline_versions(Versions, 26),
            pending = slg_store_migrator:schema_status(),
            {ok, [27, 28]} = slg_store_api:migrate(),
            ready = slg_store_migrator:schema_status(),
            ok;
        {false, true} ->
            ok = slg_store_migrator:validate_baseline_versions(Versions, 28),
            ready = slg_store_migrator:schema_status(),
            ok;
        _ ->
            error({invalid_stage13_schema_versions, Versions})
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    _ = application:stop(slg_store),
    ok.

-spec migration_recovery(list()) -> ok.
migration_recovery(_Config) ->
    lists:foreach(fun(Version) ->
        {ok, _Columns, [[Name, Checksum]]} = slg_store_api:query(
            <<"SELECT name, checksum FROM schema_migrations WHERE version = ?">>, [Version]),
        try
            ok = slg_store_api:query(
                <<"DELETE FROM schema_migrations WHERE version = ?">>, [Version]),
            pending = slg_store_migrator:schema_status(),
            {ok, [Version]} = slg_store_api:migrate(),
            ready = slg_store_migrator:schema_status()
        after
            ok = restore_migration(Version, Name, Checksum)
        end
    end, [27, 28]),
    ok.

-spec drifted_migrations_are_rejected(list()) -> ok.
drifted_migrations_are_rejected(_Config) ->
    ok = reject_drift(27,
        <<"ALTER TABLE outbox_events DROP FOREIGN KEY fk_outbox_ws_recipient_player">>,
        <<"ALTER TABLE outbox_events ADD CONSTRAINT fk_outbox_ws_recipient_player "
            "FOREIGN KEY (recipient_player_id) REFERENCES players(id) "
            "ON DELETE RESTRICT ON UPDATE RESTRICT">>),
    ok = reject_drift(28,
        <<"ALTER TABLE websocket_deliveries DROP INDEX idx_websocket_deliveries_claim">>,
        <<"ALTER TABLE websocket_deliveries ADD KEY idx_websocket_deliveries_claim "
            "(acked_at, failed_at, next_attempt_at, claim_until, delivery_id)">>),
    ready = slg_store_migrator:schema_status(),
    ok.

-spec project_claim_release_and_ack(list()) -> ok.
project_claim_release_and_ack(_Config) ->
    Fixture = fixture("lifecycle"),
    ok = insert_player(Fixture),
    EventId = maps:get(event_id, Fixture),
    PlayerId = maps:get(player_id, Fixture),
    OwnerA = unique_id("delivery-owner-a"),
    OwnerB = unique_id("delivery-owner-b"),
    try
        ok = enqueue_event(Fixture),
        {ok, ClaimedOutbox} = slg_store_api:claim_outbox(OwnerA, 30, 32),
        true = lists:any(fun(Event) -> maps:get(event_id, Event) =:= EventId andalso
            maps:get(recipient_player_id, Event) =:= PlayerId end, ClaimedOutbox),
        {ok, #{outcome := projected, delivery_id := DeliveryId}} =
            slg_store_api:project_ws_delivery(EventId, OwnerA),
        {ok, #{outcome := already_projected, delivery_id := DeliveryId}} =
            slg_store_api:project_ws_delivery(EventId, OwnerB),
        {ok, _Columns, [[1, 1]]} = slg_store_api:query(
            <<"SELECT COUNT(*), COUNT(DISTINCT delivery_id) FROM websocket_deliveries "
                "WHERE event_id = ?">>, [EventId]),
        {ok, DeliveriesA} = slg_store_api:claim_ws_deliveries(OwnerA, 30, 32),
        true = lists:any(fun(Delivery) -> maps:get(delivery_id, Delivery) =:= DeliveryId end,
            DeliveriesA),
        {ok, pending} = slg_store_api:release_ws_delivery(
            DeliveryId, OwnerA, no_online_connection),
        ok = slg_store_api:query(
            <<"UPDATE websocket_deliveries SET next_attempt_at = "
                "TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE delivery_id = ?">>,
            [DeliveryId]),
        {ok, DeliveriesB} = slg_store_api:claim_ws_deliveries(OwnerB, 30, 32),
        true = lists:any(fun(Delivery) -> maps:get(delivery_id, Delivery) =:= DeliveryId end,
            DeliveriesB),
        {error, #{class := forbidden, code := ws_delivery_wrong_player}} =
            slg_store_api:ack_ws_deliveries(PlayerId + 1, [DeliveryId]),
        {ok, #{acked := 1, already_acked := 0}} =
            slg_store_api:ack_ws_deliveries(PlayerId, [DeliveryId, DeliveryId]),
        {ok, #{acked := 0, already_acked := 1}} =
            slg_store_api:ack_ws_deliveries(PlayerId, [DeliveryId]),
        #{pending := 0} = slg_store_api:ws_delivery_health()
    after
        ok = cleanup_fixture(Fixture)
    end,
    ok.

-spec expired_claims_are_fenced(list()) -> ok.
expired_claims_are_fenced(_Config) ->
    ProjectionFixture = fixture("expired-outbox"),
    DeliveryFixture = fixture("expired-delivery"),
    ok = insert_player(ProjectionFixture),
    ok = insert_player(DeliveryFixture),
    OwnerA = unique_id("expired-owner-a"),
    OwnerB = unique_id("expired-owner-b"),
    try
        ok = enqueue_event(ProjectionFixture),
        ProjectionEventId = maps:get(event_id, ProjectionFixture),
        {ok, _} = slg_store_api:claim_outbox(OwnerA, 30, 32),
        ok = expire_outbox_claim(ProjectionEventId),
        {error, #{class := not_owner, code := outbox_claim_expired}} =
            slg_store_api:project_ws_delivery(ProjectionEventId, OwnerA),
        {ok, _Columns, [[0]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM websocket_deliveries WHERE event_id = ?">>,
            [ProjectionEventId]),

        ok = enqueue_event(DeliveryFixture),
        DeliveryEventId = maps:get(event_id, DeliveryFixture),
        {ok, _} = slg_store_api:claim_outbox(OwnerA, 30, 32),
        {ok, #{delivery_id := DeliveryId}} =
            slg_store_api:project_ws_delivery(DeliveryEventId, OwnerA),
        {ok, _} = slg_store_api:claim_ws_deliveries(OwnerA, 30, 32),
        ok = expire_delivery_claim(DeliveryId),
        {error, #{class := not_owner, code := ws_delivery_claim_expired}} =
            slg_store_api:release_ws_delivery(DeliveryId, OwnerA, disconnected),
        {ok, _} = slg_store_api:claim_ws_deliveries(OwnerB, 30, 32),
        {error, #{class := not_owner}} =
            slg_store_api:release_ws_delivery(DeliveryId, OwnerA, stale_owner),
        {ok, pending} = slg_store_api:release_ws_delivery(
            DeliveryId, OwnerB, no_online_connection),
        {ok, _Columns2, [[1, 0]]} = slg_store_api:query(
            <<"SELECT attempts >= 2, failed_at IS NOT NULL FROM websocket_deliveries "
                "WHERE delivery_id = ?">>, [DeliveryId])
    after
        ok = cleanup_fixture(ProjectionFixture),
        ok = cleanup_fixture(DeliveryFixture)
    end,
    ok.

-spec reject_drift(pos_integer(), binary(), binary()) -> ok.
reject_drift(Version, BreakSql, RestoreSql) ->
    {ok, _Columns, [[Name, Checksum]]} = slg_store_api:query(
        <<"SELECT name, checksum FROM schema_migrations WHERE version = ?">>, [Version]),
    try
        ok = slg_store_api:query(
            <<"DELETE FROM schema_migrations WHERE version = ?">>, [Version]),
        ok = slg_store_api:query(BreakSql, []),
        {error, {migration_failed, Version, _Reason}} = slg_store_api:migrate(),
        {ok, _CountColumns, [[0]]} = slg_store_api:query(
            <<"SELECT COUNT(*) FROM schema_migrations WHERE version = ?">>, [Version])
    after
        _ = slg_store_api:query(RestoreSql, []),
        ok = restore_migration(Version, Name, Checksum)
    end,
    ok.

-spec restore_migration(pos_integer(), term(), term()) -> ok.
restore_migration(Version, Name, Checksum) ->
    slg_store_api:query(
        <<"INSERT INTO schema_migrations (version, name, checksum) VALUES (?, ?, ?) "
            "ON DUPLICATE KEY UPDATE name = VALUES(name), checksum = VALUES(checksum)">>,
        [Version, Name, Checksum]).

-spec fixture(string()) -> map().
fixture(Tag) ->
    Base = erlang:unique_integer([positive]),
    #{world_id => 800000000 + Base, account_id => 810000000 + Base,
        player_id => 820000000 + Base,
        event_id => unique_id("event-" ++ Tag), tag => list_to_binary(Tag)}.

-spec insert_player(map()) -> ok.
insert_player(#{world_id := WorldId, account_id := AccountId, player_id := PlayerId,
        tag := Tag}) ->
    ok = slg_store_api:query(
        <<"INSERT INTO worlds (id, world_name, width, height) VALUES (?, ?, 64, 64)">>,
        [WorldId, <<"stage13-", Tag/binary>>]),
    ok = slg_store_api:query(
        <<"INSERT INTO accounts (id, account_name, password_hash) VALUES (?, ?, ?)">>,
        [AccountId, <<"s13-", Tag/binary, "-", (integer_to_binary(AccountId))/binary>>,
            <<"000000000000000000000000000000000000000000000000000000000000">>]),
    slg_store_api:query(
        <<"INSERT INTO players (id, account_id, world_id, player_name, "
            "player_name_normalized) VALUES (?, ?, ?, ?, ?)">>,
        [PlayerId, AccountId, WorldId, <<"p-", Tag/binary>>,
            <<"p-", Tag/binary, "-", (integer_to_binary(PlayerId))/binary>>]).

-spec enqueue_event(map()) -> ok.
enqueue_event(#{event_id := EventId, player_id := PlayerId, tag := Tag}) ->
    Event = #{event_id => EventId, aggregate_type => <<"player">>,
        aggregate_id => PlayerId, recipient_player_id => PlayerId,
        event_type => <<"task.changed.v1">>, correlation_id => unique_id("correlation"),
        payload => #{player_id => PlayerId, tag => Tag}, payload_version => 1},
    {ok, ok} = slg_store_api:transaction(fun(Tx) ->
        case slg_store_api:enqueue_outbox(Tx, Event) of
            ok -> {ok, ok};
            {error, Reason} -> {error, Reason}
        end
    end),
    ok.

-spec expire_outbox_claim(binary()) -> ok.
expire_outbox_claim(EventId) ->
    slg_store_api:query(
        <<"UPDATE outbox_events SET claim_until = "
            "TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE event_id = ?">>, [EventId]).

-spec expire_delivery_claim(pos_integer()) -> ok.
expire_delivery_claim(DeliveryId) ->
    slg_store_api:query(
        <<"UPDATE websocket_deliveries SET claim_until = "
            "TIMESTAMPADD(SECOND, -1, UTC_TIMESTAMP(6)) WHERE delivery_id = ?">>,
        [DeliveryId]).

-spec cleanup_fixture(map()) -> ok.
cleanup_fixture(#{event_id := EventId, player_id := PlayerId, account_id := AccountId,
        world_id := WorldId}) ->
    _ = slg_store_api:query(
        <<"DELETE FROM websocket_deliveries WHERE event_id = ?">>, [EventId]),
    _ = slg_store_api:query(<<"DELETE FROM outbox_events WHERE event_id = ?">>, [EventId]),
    _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]),
    _ = slg_store_api:query(<<"DELETE FROM worlds WHERE id = ?">>, [WorldId]),
    ok.

-spec applied_versions() -> {ok, [pos_integer()]} | {error, term()}.
applied_versions() ->
    case slg_store_api:query(
            <<"SELECT version FROM schema_migrations ORDER BY version">>, []) of
        {ok, _Columns, Rows} -> {ok, [to_integer(Version) || [Version] <- Rows]};
        {error, Reason} -> {error, Reason}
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
        false -> receive after 100 -> wait_until(Predicate, Remaining - 100) end
    end.

-spec unique_id(string()) -> binary().
unique_id(Prefix) ->
    Raw = iolist_to_binary([Prefix, $-, integer_to_list(erlang:unique_integer([positive]))]),
    binary:part(Raw, 0, min(36, byte_size(Raw))).

-spec to_integer(term()) -> integer().
to_integer(Value) when is_integer(Value) -> Value;
to_integer(Value) when is_binary(Value) -> binary_to_integer(Value);
to_integer(Value) when is_list(Value) -> list_to_integer(Value).
