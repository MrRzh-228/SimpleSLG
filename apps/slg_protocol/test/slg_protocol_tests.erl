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
            unit_count => 100, version => 1, world_id => 1, x => 0, y => 4}]},
    {ok, Binary} = slg_protocol_api:encode_payload(player_snapshot_response, Snapshot),
    {ok, Decoded} = slg_protocol_api:decode_payload(player_snapshot_response, Binary),
    ?assertEqual(7, maps:get(player_id, Decoded)),
    [Troop] = maps:get(troops, Decoded),
    ?assertMatch(#{world_id := 1, x := 0, y := 4}, Troop),
    ?assertEqual(4, length(maps:get(resources, Decoded, [])) +
        length(maps:get(buildings, Decoded, [])) +
        length(maps:get(troops, Decoded, [])) + 1).

session_replaced_round_trip_test() ->
    {ok, Binary} = slg_protocol_api:encode_payload(session_replaced, #{player_id => 7}),
    ?assertEqual({ok, #{player_id => 7}},
        slg_protocol_api:decode_payload(session_replaced, Binary)).

ws_delivery_and_ack_round_trip_test() ->
    {ok, EventPayload} = slg_protocol_api:encode_payload(march_changed,
        #{march_id => 9, troop_id => 7, world_id => 1, state => <<"completed">>,
            x => 32, y => 2, task_id => <<>>}),
    Delivery = #{delivery_id => 42, event_id => <<"event-00000042">>,
        event_type => <<"march.changed.v1">>, correlation_id => <<"corr-42">>,
        payload => EventPayload, payload_version => 1, occurred_at => 1700000000},
    {ok, DeliveryBinary} = slg_protocol_api:encode_payload(ws_delivery, Delivery),
    ?assertEqual({ok, Delivery},
        slg_protocol_api:decode_payload(ws_delivery, DeliveryBinary)),
    ?assertEqual(<<"ws.delivery.v1">>, slg_protocol_api:message_type(ws_delivery)),
    Ids = lists:seq(1, 32),
    {ok, AckRequest} = slg_protocol_api:encode_payload(
        ack_ws_deliveries_request, #{delivery_ids => Ids}),
    ?assertEqual({ok, #{delivery_ids => Ids}},
        slg_protocol_api:decode_payload(ack_ws_deliveries_request, AckRequest)),
    {ok, AckResponse} = slg_protocol_api:encode_payload(
        ack_ws_deliveries_response, #{acked => 30, already_acked => 2}),
    ?assertEqual({ok, #{acked => 30, already_acked => 2}},
        slg_protocol_api:decode_payload(ack_ws_deliveries_response, AckResponse)).

published_envelope_field_numbers_remain_stable_test() ->
    %% 直接用 generated codec 构造已发布字段，防止追加 message 意外改写 Envelope 1..7。
    Envelope = #{schema_version => 1, message_type => <<"ws.delivery.v1">>,
        correlation_id => <<"corr">>, command_id => <<"command-1234">>, actor_id => 7,
        payload => <<1, 2, 3>>, sent_at_ms => 99},
    ?assertEqual(Envelope, slg_protocol_v1_pb:decode_msg(
        slg_protocol_v1_pb:encode_msg(Envelope, 'Envelope'), 'Envelope')).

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

map_view_round_trip_test() ->
    Request = #{world_id => 1, center_x => 31, center_y => 31, radius => 2},
    {ok, RequestBinary} = slg_protocol_api:encode_payload(get_map_view_request, Request),
    ?assertEqual({ok, Request},
        slg_protocol_api:decode_payload(get_map_view_request, RequestBinary)),
    Tile = #{x => 31, y => 31, terrain_type => <<"plain">>, passable => true,
        move_cost => 1, version => 1},
    Building = #{building_id => 7, player_id => 9, x => 31, y => 31,
        building_type => <<"fort">>, state => <<"constructing">>, finish_at => 123456},
    Response = #{world_id => 1, center_x => 31, center_y => 31,
        min_x => 29, min_y => 29, max_x => 33, max_y => 33, tiles => [Tile],
        buildings => [Building]},
    {ok, ResponseBinary} = slg_protocol_api:encode_payload(get_map_view_response, Response),
    ?assertEqual({ok, Response},
        slg_protocol_api:decode_payload(get_map_view_response, ResponseBinary)).

world_build_round_trip_test() ->
    Request = #{world_id => 1, x => 3, y => 2, building_type => <<"fort">>},
    {ok, RequestBinary} = slg_protocol_api:encode_payload(start_world_build_request, Request),
    ?assertEqual({ok, Request},
        slg_protocol_api:decode_payload(start_world_build_request, RequestBinary)),
    Building = #{building_id => 7, world_id => 1, player_id => 9, x => 3, y => 2,
        building_type => <<"fort">>, state => <<"constructing">>,
        task_id => <<"task-world-0001">>, started_at => 100, finish_at => 220, version => 1},
    Response = #{building => Building, resources => []},
    {ok, ResponseBinary} = slg_protocol_api:encode_payload(start_world_build_response, Response),
    ?assertEqual({ok, Response},
        slg_protocol_api:decode_payload(start_world_build_response, ResponseBinary)),
    {ok, TileEvent} = slg_protocol_api:encode_payload(tile_changed,
        #{world_id => 1, x => 3, y => 2, building_id => 7,
            building_state => <<"constructing">>, task_id => <<"task-world-0001">>}),
    ?assertMatch({ok, #{building_id := 7}},
        slg_protocol_api:decode_payload(tile_changed, TileEvent)),
    {ok, TaskEvent} = slg_protocol_api:encode_payload(task_changed,
        #{task_id => <<"task-world-0001">>, task_type => <<"world.fort.complete.v1">>,
            status => <<"pending">>, aggregate_id => 7}),
    ?assertMatch({ok, #{status := <<"pending">>}},
        slg_protocol_api:decode_payload(task_changed, TaskEvent)).

march_round_trip_test() ->
    Request = #{troop_id => 7, world_id => 1, start_x => 31, start_y => 2,
        target_x => 32, target_y => 2},
    {ok, RequestBinary} = slg_protocol_api:encode_payload(start_march_request, Request),
    ?assertEqual({ok, Request},
        slg_protocol_api:decode_payload(start_march_request, RequestBinary)),
    March = #{march_id => 9, troop_id => 7, world_id => 1, state => <<"marching">>,
        path => [#{x => 31, y => 2}, #{x => 32, y => 2}], path_cost => 1,
        started_at => 100, arrive_at => 101, arrival_task_id => <<"arrival-1">>, version => 1},
    {ok, ResponseBinary} = slg_protocol_api:encode_payload(start_march_response,
        #{march => March}),
    ?assertEqual({ok, #{march => March}},
        slg_protocol_api:decode_payload(start_march_response, ResponseBinary)),
    {ok, EventBinary} = slg_protocol_api:encode_payload(march_changed,
        #{march_id => 9, troop_id => 7, world_id => 1, state => <<"completed">>,
            x => 32, y => 2, task_id => <<"confirm-1">>}),
    ?assertMatch({ok, #{state := <<"completed">>}},
        slg_protocol_api:decode_payload(march_changed, EventBinary)).

world_status_queries_round_trip_test() ->
    Building = #{building_id => 7, world_id => 1, player_id => 9, x => 3, y => 2,
        building_type => <<"fort">>, state => <<"completed">>,
        task_id => <<"task-world-0001">>, started_at => 100, finish_at => 220, version => 2},
    {ok, BuildingRequest} = slg_protocol_api:encode_payload(
        get_world_building_status_request, #{building_id => 7}),
    ?assertEqual({ok, #{building_id => 7}}, slg_protocol_api:decode_payload(
        get_world_building_status_request, BuildingRequest)),
    {ok, BuildingResponse} = slg_protocol_api:encode_payload(
        get_world_building_status_response, #{building => Building}),
    ?assertMatch({ok, #{building := #{state := <<"completed">>}}},
        slg_protocol_api:decode_payload(get_world_building_status_response, BuildingResponse)),

    March = #{march_id => 9, troop_id => 7, world_id => 1, state => <<"completed">>,
        path => [#{x => 31, y => 2}, #{x => 32, y => 2}], path_cost => 1,
        started_at => 100, arrive_at => 101, arrival_task_id => <<"arrival-1">>, version => 3},
    {ok, MarchRequest} = slg_protocol_api:encode_payload(
        get_march_status_request, #{march_id => 9}),
    ?assertEqual({ok, #{march_id => 9}},
        slg_protocol_api:decode_payload(get_march_status_request, MarchRequest)),
    {ok, MarchResponse} = slg_protocol_api:encode_payload(
        get_march_status_response, #{march => March}),
    ?assertMatch({ok, #{march := #{version := 3}}},
        slg_protocol_api:decode_payload(get_march_status_response, MarchResponse)),

    Task = #{task_id => <<"task-world-0001">>, task_type => <<"world.fort.complete.v1">>,
        aggregate_type => <<"world_building">>, aggregate_id => 7,
        status => <<"succeeded">>, deadline => 220, attempts => 1,
        max_attempts => 10, completed_at => 221},
    {ok, TaskRequest} = slg_protocol_api:encode_payload(
        get_task_status_request, #{task_id => <<"task-world-0001">>}),
    ?assertEqual({ok, #{task_id => <<"task-world-0001">>}},
        slg_protocol_api:decode_payload(get_task_status_request, TaskRequest)),
    {ok, TaskResponse} = slg_protocol_api:encode_payload(
        get_task_status_response, #{task => Task}),
    ?assertMatch({ok, #{task := #{status := <<"succeeded">>}}},
        slg_protocol_api:decode_payload(get_task_status_response, TaskResponse)).

max_configured_map_view_fits_envelope_test() ->
    WorstTile = #{x => 16#FFFFFFFF, y => 16#FFFFFFFF,
        terrain_type => <<"0123456789abcdef">>, passable => true,
        move_cost => 16#FFFFFFFF, version => 16#FFFFFFFFFFFFFFFF},
    Response = #{world_id => 16#FFFFFFFFFFFFFFFF,
        center_x => 16#FFFFFFFF, center_y => 16#FFFFFFFF,
        min_x => 16#FFFFFFFF, min_y => 16#FFFFFFFF,
        max_x => 16#FFFFFFFF, max_y => 16#FFFFFFFF,
        tiles => lists:duplicate(1225, WorstTile)},
    {ok, Payload} = slg_protocol_api:encode_payload(get_map_view_response, Response),
    ?assertMatch({ok, _}, slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(get_map_view_response),
        correlation_id => binary:copy(<<"c">>, 64),
        command_id => binary:copy(<<"m">>, 64),
        actor_id => 16#FFFFFFFFFFFFFFFF, payload => Payload,
        sent_at_ms => 16#FFFFFFFFFFFFFFFF})).
