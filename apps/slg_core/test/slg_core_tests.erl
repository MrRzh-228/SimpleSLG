-module(slg_core_tests).

-include_lib("eunit/include/eunit.hrl").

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
