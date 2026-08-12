-module(slg_protocol_tests).

-include_lib("eunit/include/eunit.hrl").

envelope_round_trip_test() ->
    {ok, AuthPayload} = slg_protocol_api:encode_payload(ws_auth_request,
        #{access_token => <<"header.payload.signature">>}),
    Envelope = #{message_type => slg_protocol_api:message_type(ws_auth_request),
        correlation_id => <<"corr-1">>, command_id => <<"cmd-12345678">>,
        actor_id => 0, payload => AuthPayload, sent_at_ms => 1234},
    {ok, Binary} = slg_protocol_api:encode_envelope(Envelope),
    {ok, Decoded} = slg_protocol_api:decode_envelope(Binary),
    ?assertEqual(1, maps:get(schema_version, Decoded)),
    ?assertEqual(<<"corr-1">>, maps:get(correlation_id, Decoded)),
    {ok, Auth} = slg_protocol_api:decode_payload(ws_auth_request,
        maps:get(payload, Decoded)),
    ?assertEqual(<<"header.payload.signature">>, maps:get(access_token, Auth)).

unsupported_version_test() ->
    Binary = slg_protocol_v1_pb:encode_msg(#{schema_version => 2,
        message_type => <<"ping.request.v1">>}, 'Envelope'),
    ?assertMatch({error, #{code := unsupported_or_invalid_envelope}},
        slg_protocol_api:decode_envelope(Binary)).

rejects_oversized_frame_test() ->
    ?assertMatch({error, #{code := frame_too_large}},
        slg_protocol_api:decode_envelope(binary:copy(<<0>>, 65537))).

player_snapshot_round_trip_test() ->
    Snapshot = #{player_id => 7, account_id => 3, world_id => 1,
        player_name => <<"player_03">>, player_version => 1,
        city_id => 9, city_name => <<228, 184, 187, 229, 159, 142>>,
        city_x => 2, city_y => 2,
        city_version => 1,
        resources => [#{resource_type => <<"wood">>, amount => 1000,
            capacity => 10000, rate_per_second => 1, version => 1}],
        buildings => [#{building_id => 11, slot_no => 1,
            building_type => <<"wood_field">>, level => 1, state => <<"idle">>,
            version => 1}],
        troops => [#{troop_id => 13, troop_no => 1, state => <<"idle">>,
            unit_count => 100, version => 1}]},
    {ok, Binary} = slg_protocol_api:encode_payload(player_snapshot_response, Snapshot),
    {ok, Decoded} = slg_protocol_api:decode_payload(player_snapshot_response, Binary),
    ?assertEqual(7, maps:get(player_id, Decoded)),
    ?assertEqual(4, length(maps:get(resources, Decoded, [])) +
        length(maps:get(buildings, Decoded, [])) +
        length(maps:get(troops, Decoded, [])) + 1).

session_replaced_round_trip_test() ->
    {ok, Binary} = slg_protocol_api:encode_payload(session_replaced, #{player_id => 7}),
    ?assertEqual({ok, #{player_id => 7}},
        slg_protocol_api:decode_payload(session_replaced, Binary)).

building_upgrade_round_trip_test() ->
    {ok, RequestBinary} = slg_protocol_api:encode_payload(upgrade_city_building_request,
        #{building_id => 11}),
    ?assertEqual({ok, #{building_id => 11}},
        slg_protocol_api:decode_payload(upgrade_city_building_request, RequestBinary)),
    Response = #{building => #{building_id => 11, slot_no => 1,
            building_type => <<"wood_field">>, level => 1, state => <<"upgrading">>,
            version => 2, finish_at => 123456, task_id => <<"task-12345678">>},
        resources => [#{resource_type => <<"wood">>, amount => 900, capacity => 10000,
            rate_per_second => 1, version => 2}]},
    {ok, ResponseBinary} = slg_protocol_api:encode_payload(upgrade_city_building_response,
        Response),
    {ok, Decoded} = slg_protocol_api:decode_payload(upgrade_city_building_response,
        ResponseBinary),
    ?assertEqual(11, maps:get(building_id, maps:get(building, Decoded))).
