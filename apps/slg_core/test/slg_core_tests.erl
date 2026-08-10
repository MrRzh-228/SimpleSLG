-module(slg_core_tests).

-include_lib("eunit/include/eunit.hrl").

valid_game_config_test() ->
    Config = #{
        <<"schema_version">> => 1,
        <<"game_version">> => <<"test">>,
        <<"world">> => #{
            <<"width">> => 256,
            <<"height">> => 256,
            <<"partition_width">> => 32,
            <<"partition_height">> => 32
        },
        <<"resources">> => #{<<"types">> => [<<"wood">>, <<"stone">>]}
    },
    ?assertEqual(ok, slg_core_config:validate(Config)).

invalid_partition_config_test() ->
    Config = #{
        <<"schema_version">> => 1,
        <<"game_version">> => <<"test">>,
        <<"world">> => #{
            <<"width">> => 250,
            <<"height">> => 256,
            <<"partition_width">> => 32,
            <<"partition_height">> => 32
        },
        <<"resources">> => #{<<"types">> => [<<"wood">>]}
    },
    ?assertMatch({error, [#{reason := not_divisor}]}, slg_core_config:validate(Config)).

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
