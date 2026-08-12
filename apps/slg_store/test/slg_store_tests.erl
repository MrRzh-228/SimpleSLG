-module(slg_store_tests).

-include_lib("eunit/include/eunit.hrl").

-export([monotonic_ms/0]).

valid_outbox_event_test() ->
    ?assertEqual(ok, slg_store_outbox:validate(valid_event())).

invalid_outbox_event_test() ->
    Event = (valid_event())#{event_id => <<>>, payload_version => 0},
    ?assertEqual({error, [event_id, payload_version]}, slg_store_outbox:validate(Event)).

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
