-module(slg_store_tests).

-include_lib("eunit/include/eunit.hrl").

-export([monotonic_ms/0]).

valid_outbox_event_test() ->
    ?assertEqual(ok, slg_store_outbox:validate(valid_event())).

invalid_outbox_event_test() ->
    Event = (valid_event())#{event_id => <<>>, payload_version => 0},
    ?assertEqual({error, [event_id, payload_version]}, slg_store_outbox:validate(Event)).

outbox_ws_recipient_is_explicit_and_optional_test() ->
    ?assertEqual(ok, slg_store_outbox:validate(valid_event())),
    ?assertEqual(ok, slg_store_outbox:validate(
        (valid_event())#{recipient_player_id => 42})),
    ?assertEqual({error, [recipient_player_id]}, slg_store_outbox:validate(
        (valid_event())#{recipient_player_id => 0})).

ws_delivery_bounds_and_backoff_test() ->
    ?assertEqual(ok, slg_store_ws_delivery:validate_claim(<<"delivery-owner">>, 30, 32)),
    ?assertMatch({error, #{code := invalid_ws_delivery_claim}},
        slg_store_ws_delivery:validate_claim(<<>>, 30, 32)),
    ?assertEqual({ok, [1, 2]}, slg_store_ws_delivery:validate_ack(7, [2, 1, 2])),
    ?assertMatch({error, #{code := invalid_ws_delivery_ack}},
        slg_store_ws_delivery:validate_ack(7, lists:seq(1, 33))),
    ?assertEqual(1, slg_store_ws_delivery:backoff_seconds(1, 300)),
    ?assertEqual(8, slg_store_ws_delivery:backoff_seconds(4, 300)),
    ?assertEqual(300, slg_store_ws_delivery:backoff_seconds(20, 300)).

disabled_store_health_test() ->
    Previous = application:get_env(slg_store, enabled),
    ok = application:set_env(slg_store, enabled, false),
    try
        ?assertEqual(
            #{enabled => false, mysql_connections => 0, redis_connections => 0},
            slg_store_pool:health()
        )
    after
        restore_env(enabled, Previous)
    end.

migration_role_starts_only_mysql_and_admission_test() ->
    ?assertEqual([slg_store_mysql_pool_sup, slg_store_pool],
        slg_store_sup:child_ids_for_role("migrate", true)),
    ?assertEqual([slg_store_mysql_pool_sup, slg_store_redis_pool_sup, slg_store_pool],
        slg_store_sup:child_ids_for_role("scheduler", true)),
    ?assertEqual([], slg_store_sup:child_ids_for_role("migrate", false)).

disabled_store_facades_return_unavailable_test() ->
    Previous = application:get_env(slg_store, enabled),
    ok = application:set_env(slg_store, enabled, false),
    try
        ?assertMatch(
            {error, #{class := unavailable, backend := mysql, retryable := true}},
            slg_store_api:query(<<"SELECT 1">>, [])
        ),
        ?assertMatch(
            {error, #{class := unavailable, backend := mysql, retryable := true}},
            slg_store_api:transaction(fun(_Tx) -> {ok, unreachable} end)
        ),
        ?assertMatch(
            {error, #{class := unavailable, backend := redis, retryable := true}},
            slg_store_api:redis([<<"PING">>])
        )
    after
        restore_env(enabled, Previous)
    end.

wrapped_deadlock_is_retryable_test() ->
    DriverError = {{1213, <<"40001">>, <<"deadlock">>}, [{mysql, transaction, 3, []}]},
    ?assertEqual(
        #{class => concurrency, code => 1213, retryable => true},
        slg_store_error:mysql(DriverError)
    ).

migrations_are_sorted_test() ->
    Directory = test_directory(),
    ok = file:make_dir(Directory),
    try
        ok = file:write_file(filename:join(Directory, "010_tenth.sql"), <<"SELECT 10">>),
        ok = file:write_file(filename:join(Directory, "002_second.sql"), <<"SELECT 2">>),
        {ok, Migrations} = slg_store_migrator:migrations(Directory),
        ?assertEqual([2, 10], [maps:get(version, Item) || Item <- Migrations])
    after
        ok = delete_test_directory(Directory)
    end.

schema_state_test() ->
    A = crypto:hash(sha256, <<"a">>),
    B = crypto:hash(sha256, <<"b">>),
    ?assertEqual(ready, slg_store_migrator:schema_state(#{1 => A}, #{1 => A})),
    ?assertEqual(pending, slg_store_migrator:schema_state(#{1 => A, 2 => B}, #{1 => A})),
    ?assertEqual(incompatible, slg_store_migrator:schema_state(#{1 => A}, #{1 => A, 2 => B})),
    ?assertEqual(checksum_mismatch,
        slg_store_migrator:schema_state(#{1 => A}, #{1 => B})).

stage_migration_baseline_requires_exact_contiguous_versions_test() ->
    ?assertEqual(ok, slg_store_migrator:validate_baseline_versions(
        lists:seq(1, 21), 21)),
    ?assertMatch({error, {invalid_migration_baseline, 21, []}},
        slg_store_migrator:validate_baseline_versions([], 21)),
    ?assertMatch({error, {invalid_migration_baseline, 21, _}},
        slg_store_migrator:validate_baseline_versions(
            lists:delete(13, lists:seq(1, 21)), 21)),
    ?assertMatch({error, {invalid_migration_baseline, 21, _}},
        slg_store_migrator:validate_baseline_versions(lists:seq(1, 22), 21)).

valid_task_test() ->
    ?assertEqual(ok, slg_store_tasks:validate(valid_task())).

task_defaults_are_valid_test() ->
    ?assertEqual(ok, slg_store_tasks:validate(maps:remove(max_attempts, valid_task()))).

invalid_task_test() ->
    Task = (valid_task())#{task_id => <<>>, deadline => -1, payload_version => 0},
    ?assertEqual({error, [task_id, deadline, payload_version]}, slg_store_tasks:validate(Task)).

task_backoff_is_bounded_test() ->
    ?assertEqual(1, slg_store_tasks:backoff_seconds(1, 300)),
    ?assertEqual(8, slg_store_tasks:backoff_seconds(4, 300)),
    ?assertEqual(10, slg_store_tasks:backoff_seconds(20, 10)).

march_recoverable_retry_policy_is_explicit_test() ->
    ?assertEqual(recoverable, slg_store_tasks:retry_policy(
        <<"world.march.arrive.v1">>, #{retryable => true, code => not_owner})),
    ?assertEqual(recoverable, slg_store_tasks:retry_policy(
        <<"world.march.source_confirm.v1">>, {task_not_accepted, backpressure})),
    ?assertEqual(permanent, slg_store_tasks:retry_policy(
        <<"world.march.arrive.v1">>, #{retryable => false, code => invalid_task})),
    ?assertEqual(permanent, slg_store_tasks:retry_policy(
        <<"world.fort.complete.v1">>, #{retryable => true})).

expired_march_claim_reopens_exhausted_attempt_cycle_test() ->
    ?assertEqual(0, slg_store_tasks:expired_recovery_attempts(
        <<"world.march.arrive.v1">>, 10, 10)),
    ?assertEqual(0, slg_store_tasks:expired_recovery_attempts(
        <<"world.march.source_confirm.v1">>, 11, 10)),
    ?assertEqual(9, slg_store_tasks:expired_recovery_attempts(
        <<"world.march.arrive.v1">>, 9, 10)),
    ?assertEqual(10, slg_store_tasks:expired_recovery_attempts(
        <<"world.fort.complete.v1">>, 10, 10)).

march_migration_canonical_columns_cover_all_position_fields_test() ->
    MarchColumns = slg_store_migrator:canonical_columns(22),
    Stage23 = slg_store_migrator:canonical_columns(23),
    Stage25 = slg_store_migrator:canonical_columns(25),
    Stage26 = slg_store_migrator:canonical_columns(26),
    ?assertEqual(30, length(MarchColumns)),
    ?assertEqual(15, length(Stage23)),
    ?assertEqual(15, length(Stage25)),
    ?assertEqual(15, length(Stage26)),
    ?assertEqual(Stage23, Stage25),
    lists:foreach(fun(Name) ->
        [Stage25Column] = [Column || Column = [ColumnName | _] <- Stage25,
            ColumnName =:= Name],
        [Stage26Column] = [Column || Column = [ColumnName | _] <- Stage26,
            ColumnName =:= Name],
        ?assertMatch([Name, _, <<"YES">>, _, _], Stage25Column),
        ?assertMatch([Name, _, <<"NO">>, _, _], Stage26Column)
    end, [<<"world_id">>, <<"x">>, <<"y">>, <<"partition_x">>, <<"partition_y">>]),
    [ActiveMarchColumn] = [Column || Column = [<<"active_march_id">> | _] <- Stage26],
    ?assertMatch([<<"active_march_id">>, _, <<"YES">>, _, _], ActiveMarchColumn).

troop_migration_canonical_foreign_key_actions_test() ->
    NoAction = {<<"NO ACTION">>, <<"NO ACTION">>},
    Restrict = {<<"RESTRICT">>, <<"RESTRICT">>},
    lists:foreach(fun(Version) ->
        ?assertEqual(NoAction, slg_store_migrator:canonical_foreign_key_rules(
            Version, <<"fk_troops_player">>)),
        ?assertEqual(NoAction, slg_store_migrator:canonical_foreign_key_rules(
            Version, <<"fk_troops_city">>))
    end, [23, 25, 26]),
    lists:foreach(fun(Version) ->
        ?assertEqual(Restrict, slg_store_migrator:canonical_foreign_key_rules(
            Version, <<"fk_troops_world">>))
    end, [23, 26]),
    ?assertEqual(Restrict, slg_store_migrator:canonical_foreign_key_rules(
        26, <<"fk_troops_active_march">>)).

migration_025_and_026_split_foreign_key_rebind_test() ->
    PrivDirectory = code:priv_dir(slg_store),
    MigrationDirectory = filename:join(PrivDirectory, "migrations"),
    {ok, DropSql} = file:read_file(filename:join(MigrationDirectory,
        "025_drop_troop_world_foreign_key.sql")),
    {ok, EnforceSql} = file:read_file(filename:join(MigrationDirectory,
        "026_enforce_troop_world_position.sql")),
    ?assertEqual(1, length(binary:matches(DropSql, <<"ALTER TABLE troops">>))),
    ?assertMatch({_, _}, binary:match(DropSql, <<"DROP FOREIGN KEY fk_troops_world">>)),
    ?assertEqual(nomatch, binary:match(DropSql, <<"MODIFY COLUMN">>)),
    ?assertEqual(nomatch, binary:match(DropSql, <<"ADD CONSTRAINT">>)),
    ?assertEqual(1, length(binary:matches(EnforceSql, <<"ALTER TABLE troops">>))),
    ?assertEqual(nomatch, binary:match(EnforceSql, <<"DROP FOREIGN KEY">>)),
    assert_binary_tokens_in_order(EnforceSql, [
        <<"MODIFY COLUMN world_id BIGINT UNSIGNED NOT NULL">>,
        <<"MODIFY COLUMN partition_y INT UNSIGNED NOT NULL">>,
        <<"ADD CONSTRAINT fk_troops_world FOREIGN KEY">>,
        <<"ON DELETE RESTRICT ON UPDATE RESTRICT">>,
        <<"ADD CONSTRAINT fk_troops_active_march FOREIGN KEY">>,
        <<"ON DELETE RESTRICT ON UPDATE RESTRICT">>
    ]).

ws_delivery_migrations_have_complete_canonical_shapes_test() ->
    OutboxColumns = slg_store_migrator:canonical_columns(27),
    DeliveryColumns = slg_store_migrator:canonical_columns(28),
    ?assertEqual(18, length(OutboxColumns)),
    ?assertEqual(17, length(DeliveryColumns)),
    ?assertMatch([<<"recipient_player_id">>, <<"bigint unsigned">>, <<"YES">>, null, <<>>],
        lists:nth(5, OutboxColumns)),
    ?assertMatch([<<"delivery_id">>, <<"bigint unsigned">>, <<"NO">>, null,
        <<"auto_increment">>], hd(DeliveryColumns)),
    PrivDirectory = code:priv_dir(slg_store),
    MigrationDirectory = filename:join(PrivDirectory, "migrations"),
    {ok, RecipientSql} = file:read_file(filename:join(MigrationDirectory,
        "027_add_outbox_ws_recipient.sql")),
    {ok, DeliverySql} = file:read_file(filename:join(MigrationDirectory,
        "028_create_websocket_deliveries.sql")),
    ?assertEqual(1, length(binary:matches(RecipientSql, <<"ALTER TABLE outbox_events">>))),
    ?assertMatch({_, _}, binary:match(RecipientSql, <<"recipient_player_id">>)),
    ?assertEqual(1, length(binary:matches(DeliverySql,
        <<"CREATE TABLE websocket_deliveries">>))),
    ?assertMatch({_, _}, binary:match(DeliverySql,
        <<"UNIQUE KEY uk_websocket_deliveries_event_player">>)).

ws_delivery_check_contract_normalizes_mysql_parentheses_test() ->
    ?assertEqual(
        slg_store_migrator:canonical_check_clause(
            <<"(claim_owner IS NULL) = (claim_until IS NULL)">>),
        slg_store_migrator:canonical_check_clause(
            <<"((`claim_owner` is null) = (`claim_until` is null))">>)),
    ?assertEqual(
        slg_store_migrator:canonical_check_clause(
            <<"acked_at IS NULL OR failed_at IS NULL">>),
        slg_store_migrator:canonical_check_clause(
            <<"((`acked_at` is null) or (`failed_at` is null))">>)).

partition_lease_decision_and_epoch_test() ->
    OwnerA = <<"owner-a">>,
    ?assertEqual({acquire, 1}, slg_store_partition_lease:decide(undefined, OwnerA)),
    ?assertEqual({renew, 7}, slg_store_partition_lease:decide(
        #{owner_id => OwnerA, epoch => 7, active => true}, OwnerA)),
    ?assertEqual({takeover, 8}, slg_store_partition_lease:decide(
        #{owner_id => OwnerA, epoch => 7, active => false}, OwnerA)),
    ?assertMatch({error, #{class := not_owner, retryable := true}},
        slg_store_partition_lease:decide(
            #{owner_id => <<"owner-b">>, epoch => 7, active => true}, OwnerA)).

partition_route_codec_and_ttl_test() ->
    Route = #{partition_id => {42, 3, 5}, owner_id => <<0, 1, 255, "owner">>,
        epoch => 9, remaining_seconds => 14},
    Encoded = slg_store_partition_lease:encode_route(Route),
    ?assertEqual({ok, maps:remove(remaining_seconds, Route)},
        slg_store_partition_lease:decode_route(Encoded)),
    ?assertEqual({error, invalid_route_cache},
        slg_store_partition_lease:decode_route(<<1, 2, 3>>)),
    ?assertEqual(7, slg_store_partition_lease:cache_ttl(14, 7)),
    ?assertEqual(4, slg_store_partition_lease:cache_ttl(4, 15)),
    ?assertEqual(0, slg_store_partition_lease:cache_ttl(0, 15)).

partition_route_cache_fallback_test() ->
    Parent = self(),
    Route = #{partition_id => {1, 0, 0}, owner_id => <<"mysql-owner">>, epoch => 3,
        remaining_seconds => 10},
    Lookup = fun() -> Parent ! mysql_lookup, {ok, Route} end,
    Put = fun(Value) -> Parent ! {cache_put, Value}, ok end,
    ?assertEqual({ok, Route},
        slg_store_partition_lease:resolve_route({1, 0, 0},
            {ok, <<"corrupt">>}, Lookup, Put)),
    receive mysql_lookup -> ok after 0 -> ?assert(false) end,
    receive {cache_put, Route} -> ok after 0 -> ?assert(false) end,
    ?assertEqual({ok, Route},
        slg_store_partition_lease:resolve_route({1, 0, 0},
            {error, redis_down}, Lookup, Put)),
    receive mysql_lookup -> ok after 0 -> ?assert(false) end,
    receive {cache_put, Route} -> ok after 0 -> ?assert(false) end,
    Wrong = slg_store_partition_lease:encode_route(Route#{partition_id := {1, 9, 9}}),
    ?assertEqual({ok, Route}, slg_store_partition_lease:resolve_route(
        {1, 0, 0}, {ok, Wrong}, Lookup, Put)),
    receive mysql_lookup -> ok after 0 -> ?assert(false) end,
    receive {cache_put, Route} -> ok after 0 -> ?assert(false) end.

partition_route_slow_cache_ages_and_expires_test() ->
    PreviousClock = application:get_env(slg_store, partition_lease_clock_module),
    Key = {?MODULE, monotonic_ms},
    persistent_term:put(Key, 1000),
    ok = application:set_env(slg_store, partition_lease_clock_module, ?MODULE),
    try
        Route = #{partition_id => {1, 0, 0}, owner_id => <<"owner">>, epoch => 1,
            remaining_seconds => 2, observed_at_ms => 1000},
        SlowPut = fun(_Value) -> persistent_term:put(Key, 3100), ok end,
        ?assertMatch(#{remaining_seconds := 0, observed_at_ms := 3100},
            slg_store_partition_lease:cache_and_age(Route, SlowPut)),
        %% cache 返回后必须把 observed_at rebase；manager 的下一次 aging 只能扣新增的 600ms，
        %% 不能再次扣除前一跳已经计算过的 MySQL/Redis 耗时。
        persistent_term:put(Key, 2500),
        CacheAged = slg_store_partition_lease:age_route(
            Route#{remaining_seconds := 10, observed_at_ms := 1000}),
        ?assertMatch(#{remaining_seconds := 8, observed_at_ms := 2500}, CacheAged),
        persistent_term:put(Key, 3100),
        ?assertMatch(#{remaining_seconds := 7, observed_at_ms := 3100},
            slg_store_partition_lease:age_route(CacheAged)),
        Parent = self(),
        persistent_term:put(Key, 4000),
        Expired = Route#{observed_at_ms := 1000, remaining_seconds := 2},
        NeverPut = fun(_Value) -> Parent ! unexpected_cache_put end,
        ?assertMatch(#{remaining_seconds := 0},
            slg_store_partition_lease:cache_and_age(Expired, NeverPut)),
        receive unexpected_cache_put -> ?assert(false) after 0 -> ok end,
        ?assertMatch({error, #{class := not_owner, code := partition_unowned}},
            slg_store_partition_lease:resolve_route({1, 0, 0}, miss,
                fun() -> {ok, Expired} end, NeverPut))
    after
        persistent_term:erase(Key),
        restore_env(partition_lease_clock_module, PreviousClock)
    end.

-spec assert_binary_tokens_in_order(binary(), [binary()]) -> ok.
assert_binary_tokens_in_order(_Sql, []) -> ok;
assert_binary_tokens_in_order(Sql, [Token | Rest]) ->
    {Position, Length} = binary:match(Sql, Token),
    Next = Position + Length,
    assert_binary_tokens_in_order(binary:part(Sql, Next, byte_size(Sql) - Next), Rest).

-spec monotonic_ms() -> integer().
monotonic_ms() -> persistent_term:get({?MODULE, monotonic_ms}).

-spec valid_event() -> map().
valid_event() -> #{
    event_id => <<"00000000-0000-0000-0000-000000000001">>,
    aggregate_type => <<"player">>,
    aggregate_id => 1,
    event_type => <<"player.created">>,
    correlation_id => <<"unit-test-correlation">>,
    payload => #{<<"player_id">> => 1},
    payload_version => 1
}.

-spec valid_task() -> map().
valid_task() -> #{
    task_id => <<"task-0001">>,
    task_type => <<"resource.settlement">>,
    aggregate_type => <<"player">>,
    aggregate_id => 1,
    command_id => <<"task-command-0001">>,
    deadline => 1700000000,
    payload => #{player_id => 1},
    payload_version => 1,
    max_attempts => 10
}.

-spec test_directory() -> file:filename_all().
test_directory() ->
    filename:join(
        os:getenv("TMP", "."),
        "slg_migrations_" ++ integer_to_list(erlang:unique_integer([positive]))
    ).

-spec delete_test_directory(file:filename_all()) -> ok.
delete_test_directory(Directory) ->
    {ok, Files} = file:list_dir(Directory),
    lists:foreach(fun(File) -> ok = file:delete(filename:join(Directory, File)) end, Files),
    file:del_dir(Directory).

-spec restore_env(atom(), {ok, term()} | undefined) -> ok.
restore_env(Key, {ok, Value}) -> application:set_env(slg_store, Key, Value);
restore_env(Key, undefined) -> application:unset_env(slg_store, Key).
