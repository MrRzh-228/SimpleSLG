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
