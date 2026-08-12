-module(slg_core_tests).

-include_lib("eunit/include/eunit.hrl").

-export([utc_seconds/0]).

valid_game_config_test() ->
    Config = valid_config(),
    ?assertEqual(ok, slg_core_config:validate(Config)).

invalid_partition_config_test() ->
    Config0 = valid_config(),
    World = maps:get(<<"world">>, Config0),
    Config = Config0#{<<"world">> := World#{<<"width">> := 250}},
    ?assertMatch({error, [#{reason := not_divisor}]}, slg_core_config:validate(Config)).

invalid_registration_config_test() ->
    Config0 = valid_config(),
    World = maps:get(<<"world">>, Config0),
    Config = Config0#{<<"world">> := World#{<<"spawn_spacing">> := 2}},
    ?assertMatch({error, [#{reason := overlaps_initial_territory}]},
        slg_core_config:validate(Config)).

parse_seed_nodes_test() ->
    ?assertEqual(
        ['gateway@host', 'world@host'],
        slg_core_cluster:parse_seed_nodes(" world@host,gateway@host,world@host ")
    ),
    ?assertEqual([], slg_core_cluster:parse_seed_nodes(false)),
    ?assertEqual([], slg_core_cluster:parse_seed_nodes("invalid" )).

bounded_probe_selection_test() ->
    Seeds = ['self@host', 'connected@host', 'busy@host', 'first@host', 'second@host'],
    ?assertEqual(
        ['first@host', 'second@host'],
        slg_core_cluster:select_probe_seeds(
            Seeds,
            'self@host',
            ['connected@host'],
            ['busy@host'],
            2
        )
    ),
    ?assertEqual(
        [],
        slg_core_cluster:select_probe_seeds(Seeds, 'self@host', [], [], 0)
    ).

parse_applications_test() ->
    ?assertEqual(
        [slg_account, slg_player],
        slg_core_boot:parse_applications("slg_account, slg_player")
    ).

health_test() ->
    Health = slg_core_api:health(),
    ?assertEqual(up, maps:get(status, Health)),
    ?assertEqual(node(), maps:get(node, Health)).

replaceable_clock_test() ->
    Previous = application:get_env(slg_core, clock_module),
    ok = application:set_env(slg_core, clock_module, ?MODULE),
    try ?assertEqual(1700000000, slg_core_api:utc_seconds())
    after restore_env(slg_core, clock_module, Previous)
    end.

-spec utc_seconds() -> non_neg_integer().
utc_seconds() -> 1700000000.

service_registry_test() ->
    {ok, Started} = application:ensure_all_started(slg_core),
    Service = slg_core_test_service,
    ok = slg_core_api:join_service(Service, self()),
    try
        ?assert(lists:member(node(), slg_core_api:service_nodes(Service)))
    after
        ok = slg_core_api:leave_service(Service, self()),
        lists:foreach(fun application:stop/1, lists:reverse(Started))
    end.

-spec restore_env(atom(), atom(), undefined | {ok, term()}) -> ok.
restore_env(Application, Key, undefined) -> application:unset_env(Application, Key);
restore_env(Application, Key, {ok, Value}) -> application:set_env(Application, Key, Value).

-spec valid_config() -> map().
valid_config() -> #{
    <<"schema_version">> => 1,
    <<"game_version">> => <<"test">>,
    <<"world">> => #{<<"default_world_id">> => 1,
        <<"default_world_name">> => <<"test-world">>, <<"width">> => 256,
        <<"height">> => 256, <<"partition_width">> => 32,
        <<"partition_height">> => 32, <<"spawn_margin">> => 2,
        <<"spawn_spacing">> => 4, <<"territory_radius">> => 1},
    <<"resources">> => #{<<"types">> => [<<"wood">>, <<"stone">>],
        <<"initial">> => #{
            <<"wood">> => #{<<"amount">> => 1, <<"capacity">> => 10,
                <<"rate_per_second">> => 1},
            <<"stone">> => #{<<"amount">> => 1, <<"capacity">> => 10,
                <<"rate_per_second">> => 1}}},
    <<"registration">> => #{<<"city_name">> => <<"city">>,
        <<"initial_troop_units">> => 10,
        <<"buildings">> => [#{<<"slot">> => 1, <<"type">> => <<"warehouse">>,
            <<"level">> => 1}]},
    <<"building_upgrades">> => #{<<"max_level">> => 20,
        <<"rules">> => #{<<"warehouse">> => #{<<"duration_seconds">> => 60,
            <<"cost">> => #{<<"wood">> => 1}, <<"rate_delta">> => #{},
            <<"capacity_delta">> => #{<<"wood">> => 1}}}}
}.
