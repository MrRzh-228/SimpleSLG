-module(slg_gateway_ws_delivery_real_SUITE).

%% Stage 13 真实二进制 WebSocket 候选门禁。suite 不执行 migration，只接受外部准备的
%% 独立 v28 schema；ACK case 必须同时经过 Cowboy TCP、Protobuf、scheduler facade 与 MySQL。

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([delivery_ack_over_binary_websocket/1, reconnect_replays_unacked_delivery/1,
    replacement_and_credit_bounds/1, invalid_ack_and_payload_isolation/1,
    oversized_frame_isolated/1, world_command_to_delivery_ack/1]).

-spec all() -> [atom()].
all() -> [delivery_ack_over_binary_websocket, reconnect_replays_unacked_delivery,
    replacement_and_credit_bounds, invalid_ack_and_payload_isolation,
    oversized_frame_isolated, world_command_to_delivery_ack].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case {os:getenv("SLG_REAL_DB_TESTS"), os:getenv("SLG_STAGE13_SCHEMA"),
            os:getenv("SLG_MYSQL_DATABASE")} of
        {"true", Schema, Schema} when Schema =/= false,
                Schema =/= "slg", Schema =/= "slg_dev", Schema =/= "slg_test" ->
            init_authorized_suite(Schema, Config);
        {"true", _, _} ->
            {skip, "SLG_STAGE13_SCHEMA must equal a non-default SLG_MYSQL_DATABASE v28 clone"};
        _ ->
            {skip, "set SLG_REAL_DB_TESTS=true with an authorized Stage 13 schema clone"}
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    _ = application:stop(slg_gateway),
    _ = application:stop(slg_scheduler),
    WorldOwnerId = try slg_world_lease_manager:status() of
        #{owner_id := OwnerId} -> OwnerId;
        _ -> undefined
    catch
        _:_ -> undefined
    end,
    _ = application:stop(slg_world),
    case WorldOwnerId of
        undefined -> ok;
        _ -> _ = slg_store_api:query(
            <<"DELETE FROM partition_leases WHERE owner_instance_id = ?">>, [WorldOwnerId])
    end,
    _ = application:stop(slg_account),
    _ = application:stop(slg_player),
    _ = application:stop(slg_store),
    _ = application:stop(slg_core),
    ok.

init_authorized_suite(Schema, Config) ->
    Root = workspace_root(),
    lists:foreach(fun ensure_loaded/1,
        [slg_core, slg_store, slg_player, slg_account, slg_scheduler, slg_world,
            slg_gateway]),
    ok = application:set_env(slg_core, game_config_file,
        filename:join([Root, "apps", "slg_core", "priv", "game.v1.json"])),
    ok = application:set_env(slg_store, migration_directory,
        filename:join([Root, "apps", "slg_store", "priv", "migrations"])),
    ok = application:set_env(slg_account, bcrypt_log_rounds, 4),
    ok = application:set_env(slg_account, jwt_secret,
        <<"stage13-ws-real-secret-at-least-32-bytes">>),
    ok = application:set_env(slg_scheduler, poll_interval_ms, 60000),
    ok = application:set_env(slg_world, bootstrap_mode, persistent),
    ok = application:set_env(slg_world, bootstrap_retry_ms, 100),
    ok = application:set_env(slg_world, lease_retry_ms, 100),
    ok = application:set_env(slg_world, lease_tick_ms, 50),
    ok = application:set_env(slg_gateway, http_port, 0),
    case application:ensure_all_started(slg_account) of
        {ok, _} ->
            {ok, _} = application:ensure_all_started(slg_scheduler),
            {ok, _} = application:ensure_all_started(slg_world),
            {ok, _} = application:ensure_all_started(slg_gateway),
            case authorized_schema_ready() of
                ok ->
                    {ok, Port} = slg_gateway_http:port(),
                    [{stage13_schema, Schema}, {gateway_port, Port} | Config];
                {error, Reason} ->
                    {skip, lists:flatten(io_lib:format(
                        "authorized v28 schema preflight failed: ~p", [Reason]))}
            end;
        {error, Reason} ->
            {skip, lists:flatten(io_lib:format("application startup failed: ~p", [Reason]))}
    end.

authorized_schema_ready() ->
    case eventually(fun() ->
            case slg_store_api:health() of
                #{schema_status := ready} -> true;
                _ -> false
            end
        end, 10000) of
        ok ->
            case slg_store_api:query(
                    <<"SELECT COUNT(*), MIN(version), MAX(version), "
                        "COUNT(DISTINCT version) FROM schema_migrations">>, []) of
                {ok, _, [[28, 1, 28, 28]]} -> ok;
                Other -> {error, {schema_migrations_not_exactly_1_to_28, Other}}
            end;
        {error, Last} -> {error, {store_not_ready, Last}}
    end.

delivery_ack_over_binary_websocket(Config) ->
    Fixture = fixture(),
    ok = insert_fixture(Fixture),
    Socket = open_authenticated_ws(Config, Fixture),
    try
        EventId = enqueue_event(Fixture),
        {ok, OutboxSummary} = slg_scheduler_api:run_outbox_once(),
        true = maps:get(projected, OutboxSummary) >= 1,
        DeliveryId = delivery_id(EventId),
        {ok, DeliverySummary} = slg_scheduler_api:run_ws_delivery_once(),
        true = maps:get(accepted, DeliverySummary) >= 1,
        #{delivery_id := DeliveryId, event_id := EventId} = recv_delivery(Socket),
        false = delivery_acked(DeliveryId),
        #{acked := 1, already_acked := 0} = send_ack(
            Socket, maps:get(player_id, Fixture), [DeliveryId]),
        true = delivery_acked(DeliveryId),
        #{acked := 0, already_acked := 1} = send_ack(
            Socket, maps:get(player_id, Fixture), [DeliveryId])
    after
        gen_tcp:close(Socket),
        cleanup_fixture(Fixture)
    end.
reconnect_replays_unacked_delivery(Config) ->
    Fixture = fixture(),
    ok = insert_fixture(Fixture),
    Socket1 = open_authenticated_ws(Config, Fixture),
    try
        EventId = enqueue_event(Fixture),
        [DeliveryId] = project_events([EventId]),
        {ok, DeliverySummary} = slg_scheduler_api:run_ws_delivery_once(),
        true = maps:get(accepted, DeliverySummary) >= 1,
        #{delivery_id := DeliveryId, event_id := EventId} = recv_delivery(Socket1),
        false = delivery_acked(DeliveryId),
        ok = gen_tcp:close(Socket1),
        ok = eventually(fun() ->
            maps:get(sessions, slg_gateway_delivery_admission:health()) =:= 0
        end, 2000),
        ok = expire_delivery(DeliveryId),
        Socket2 = open_authenticated_ws(Config, Fixture),
        try
            {ok, ReplaySummary} = slg_scheduler_api:run_ws_delivery_once(),
            true = maps:get(accepted, ReplaySummary) >= 1,
            #{delivery_id := DeliveryId, event_id := EventId} = recv_delivery(Socket2),
            {ok, _, [[1, 1]]} = slg_store_api:query(
                <<"SELECT COUNT(*), COUNT(DISTINCT delivery_id) "
                    "FROM websocket_deliveries WHERE event_id = ?">>, [EventId]),
            #{acked := 1} = send_ack(
                Socket2, maps:get(player_id, Fixture), [DeliveryId])
        after
            gen_tcp:close(Socket2)
        end
    after
        safe_close(Socket1),
        cleanup_fixture(Fixture)
    end.

replacement_and_credit_bounds(Config) ->
    Fixture = fixture(),
    ok = insert_fixture(Fixture),
    OldSocket = open_authenticated_ws(Config, Fixture),
    NewSocket = open_authenticated_ws(Config, Fixture),
    try
        {ok, ReplacedEnvelope = #{message_type := <<"session.replaced.v1">>}} =
            slg_protocol_api:decode_envelope(recv_binary(OldSocket)),
        {ok, #{player_id := ReplacedPlayerId}} = slg_protocol_api:decode_payload(
            session_replaced, maps:get(payload, ReplacedEnvelope)),
        ReplacedPlayerId = maps:get(player_id, Fixture),
        ok = recv_close(OldSocket),
        EventIds = [enqueue_event(Fixture, task_payload(Index), "credit-event")
            || Index <- lists:seq(1, 33)],
        DeliveryIds = project_events(EventIds),
        {ok, FirstSummary} = slg_scheduler_api:run_ws_delivery_once(),
        32 = maps:get(accepted, FirstSummary),
        ReceivedIds = [maps:get(delivery_id, recv_delivery(NewSocket))
            || _ <- lists:seq(1, 32)],
        32 = length(lists:usort(ReceivedIds)),
        #{outstanding := 32} = slg_gateway_delivery_admission:health(),
        {ok, BusySummary} = slg_scheduler_api:run_ws_delivery_once(),
        1 = maps:get(released, BusySummary),
        [DeferredId] = DeliveryIds -- ReceivedIds,
        [AckedId | RemainingIds] = ReceivedIds,
        #{acked := 1} = send_ack(
            NewSocket, maps:get(player_id, Fixture), [AckedId]),
        ok = eventually(fun() ->
            maps:get(outstanding, slg_gateway_delivery_admission:health()) =:= 31
        end, 2000),
        ok = expire_delivery(DeferredId),
        {ok, FinalSummary} = slg_scheduler_api:run_ws_delivery_once(),
        1 = maps:get(accepted, FinalSummary),
        #{delivery_id := DeferredId} = recv_delivery(NewSocket),
        #{acked := 32} = send_ack(NewSocket, maps:get(player_id, Fixture),
            [DeferredId | RemainingIds]),
        ok = eventually(fun() ->
            maps:get(outstanding, slg_gateway_delivery_admission:health()) =:= 0
        end, 2000),
        true = lists:all(fun delivery_acked/1, DeliveryIds)
    after
        safe_close(OldSocket),
        safe_close(NewSocket),
        cleanup_fixture(Fixture)
    end.

invalid_ack_and_payload_isolation(Config) ->
    Fixture = fixture(),
    WrongFixture = fixture(),
    ok = insert_fixture(Fixture),
    ok = insert_fixture(WrongFixture),
    Socket = open_authenticated_ws(Config, Fixture),
    try
        WrongEventId = enqueue_event(WrongFixture, task_payload(1), "wrong-player-event"),
        BadEventId = enqueue_event(Fixture, #{}, "bad-payload-event"),
        GoodEventId = enqueue_event(Fixture, task_payload(2), "good-payload-event"),
        [WrongDeliveryId, BadDeliveryId, GoodDeliveryId] =
            project_events([WrongEventId, BadEventId, GoodEventId]),
        false = delivery_acked(WrongDeliveryId),
        #{error_code := <<"ws_delivery_wrong_player">>} = send_ack_error(
            Socket, maps:get(player_id, Fixture), [WrongDeliveryId]),
        false = delivery_acked(WrongDeliveryId),
        #{error_code := <<"invalid_delivery_ack_payload">>} = send_ack_error(
            Socket, maps:get(player_id, Fixture), [0]),
        #{error_code := <<"invalid_delivery_ack_payload">>} = send_ack_error(
            Socket, maps:get(player_id, Fixture), lists:seq(1, 33)),
        {ok, DeliverySummary} = slg_scheduler_api:run_ws_delivery_once(),
        true = maps:get(failed, DeliverySummary) >= 1,
        true = maps:get(accepted, DeliverySummary) >= 1,
        #{delivery_id := GoodDeliveryId, event_id := GoodEventId} = recv_delivery(Socket),
        true = delivery_failed(BadDeliveryId),
        false = delivery_acked(GoodDeliveryId),
        #{acked := 1} = send_ack(
            Socket, maps:get(player_id, Fixture), [GoodDeliveryId])
    after
        gen_tcp:close(Socket),
        cleanup_fixture(Fixture),
        cleanup_fixture(WrongFixture)
    end.

oversized_frame_isolated(Config) ->
    Fixture = fixture(),
    ok = insert_fixture(Fixture),
    Socket = open_authenticated_ws(Config, Fixture),
    try
        ok = send_masked_binary_frame(Socket, binary:copy(<<"x">>, 65537)),
        ok = recv_oversize_close(Socket),
        ok = eventually(fun() ->
            maps:get(sessions, slg_gateway_delivery_admission:health()) =:= 0
        end, 2000),
        Replacement = open_authenticated_ws(Config, Fixture),
        safe_close(Replacement)
    after
        safe_close(Socket),
        cleanup_fixture(Fixture)
    end.

world_command_to_delivery_ack(Config) ->
    Fixture = world_fixture(),
    ok = insert_fixture(Fixture),
    Socket = open_authenticated_ws(Config, Fixture),
    try
        {X, Y} = owned_build_tile(),
        CorrelationId = unique_id("world-build-correlation"),
        #{building := #{building_id := BuildingId, task_id := TaskId}} =
            send_world_build(Socket, maps:get(player_id, Fixture), CorrelationId, X, Y),
        {ok, _, EventRows} = slg_store_api:query(
            <<"SELECT event_id, event_type FROM outbox_events "
                "WHERE correlation_id = ? ORDER BY event_type">>, [CorrelationId]),
        [_, _] = EventRows,
        [<<"task.changed.v1">>, <<"tile.changed.v1">>] =
            [to_binary(EventType) || [_EventId, EventType] <- EventRows],
        EventIds = [to_binary(EventId) || [EventId, _EventType] <- EventRows],
        DeliveryIds = project_events(EventIds),
        {ok, DeliverySummary} = slg_scheduler_api:run_ws_delivery_once(),
        true = maps:get(accepted, DeliverySummary) >= 2,
        Deliveries = [recv_delivery(Socket), recv_delivery(Socket)],
        [<<"task.changed.v1">>, <<"tile.changed.v1">>] =
            lists:sort([maps:get(event_type, Delivery) || Delivery <- Deliveries]),
        #{acked := 2, already_acked := 0} = send_ack(
            Socket, maps:get(player_id, Fixture), DeliveryIds),
        true = lists:all(fun delivery_acked/1, DeliveryIds),
        {ok, _, [[<<"constructing">>, TaskId]]} = slg_store_api:query(
            <<"SELECT state, task_id FROM world_buildings WHERE id = ?">>, [BuildingId])
    after
        safe_close(Socket),
        cleanup_fixture(Fixture)
    end.

send_world_build(Socket, PlayerId, CorrelationId, X, Y) ->
    {ok, Payload} = slg_protocol_api:encode_payload(start_world_build_request,
        #{world_id => 1, x => X, y => Y, building_type => <<"fort">>}),
    {ok, Envelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(start_world_build_request),
        correlation_id => CorrelationId, command_id => unique_id("world-build-command"),
        actor_id => PlayerId, payload => Payload}),
    ok = send_masked_binary_frame(Socket, Envelope),
    {ok, Response = #{message_type := <<"world.build.start.response.v1">>}} =
        slg_protocol_api:decode_envelope(recv_binary(Socket)),
    {ok, Result} = slg_protocol_api:decode_payload(start_world_build_response,
        maps:get(payload, Response)),
    Result.

owned_build_tile() ->
    Partition = {1, 0, 0},
    ok = eventually(fun() ->
        case slg_world_api:partition_ownership(Partition) of
            {ok, #{ownership := write_owner}} -> true;
            _ -> false
        end
    end, 15000),
    {ok, _, [[X, Y]]} = slg_store_api:query(
        <<"SELECT t.x, t.y FROM tiles t LEFT JOIN world_buildings wb "
            "ON wb.world_id = t.world_id AND wb.x = t.x AND wb.y = t.y "
            "WHERE t.world_id = 1 AND t.partition_x = 0 AND t.partition_y = 0 "
            "AND t.x BETWEEN 0 AND 2 AND t.y BETWEEN 0 AND 2 "
            "AND NOT (t.x = 1 AND t.y = 1) "
            "AND t.passable = TRUE AND wb.id IS NULL ORDER BY t.y, t.x LIMIT 1">>, []),
    {to_integer(X), to_integer(Y)}.

open_authenticated_ws(Config, Fixture) ->
    Port = proplists:get_value(gateway_port, Config),
    {ok, #{access_token := Token}} = slg_account_token:issue_access(
        maps:get(account_id, Fixture)),
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port,
        [binary, {active, false}, {packet, raw}], 5000),
    Key = base64:encode(crypto:strong_rand_bytes(16)),
    ok = gen_tcp:send(Socket, ["GET /v1/game/ws HTTP/1.1\r\n",
        "Host: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n",
        "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ", Key, "\r\n\r\n"]),
    {ok, Headers} = recv_http_headers(Socket, <<>>),
    true = binary:match(Headers, <<"HTTP/1.1 101">>) =/= nomatch,
    {ok, AuthPayload} = slg_protocol_api:encode_payload(ws_auth_request,
        #{access_token => Token}),
    {ok, AuthEnvelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(ws_auth_request),
        correlation_id => unique_id("ws-auth"), payload => AuthPayload}),
    ok = send_masked_binary_frame(Socket, AuthEnvelope),
    {ok, ResponseEnvelope} = slg_protocol_api:decode_envelope(recv_binary(Socket)),
    {ok, #{authenticated := true, player_id := PlayerId}} =
        slg_protocol_api:decode_payload(ws_auth_response,
            maps:get(payload, ResponseEnvelope)),
    PlayerId = maps:get(player_id, Fixture),
    Socket.

recv_delivery(Socket) ->
    {ok, Envelope = #{message_type := <<"ws.delivery.v1">>}} =
        slg_protocol_api:decode_envelope(recv_binary(Socket)),
    {ok, Delivery} = slg_protocol_api:decode_payload(ws_delivery,
        maps:get(payload, Envelope)),
    Delivery.

send_ack(Socket, PlayerId, DeliveryIds) ->
    Response = send_ack_request(Socket, PlayerId, DeliveryIds),
    {ok, Ack} = slg_protocol_api:decode_payload(ack_ws_deliveries_response,
        maps:get(payload, Response)),
    Ack.

send_ack_error(Socket, PlayerId, DeliveryIds) ->
    Response = send_ack_request(Socket, PlayerId, DeliveryIds),
    <<"error.response.v1">> = maps:get(message_type, Response),
    {ok, Error} = slg_protocol_api:decode_payload(error_response,
        maps:get(payload, Response)),
    Error.

send_ack_request(Socket, PlayerId, DeliveryIds) ->
    {ok, Payload} = slg_protocol_api:encode_payload(
        ack_ws_deliveries_request, #{delivery_ids => DeliveryIds}),
    {ok, Envelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(ack_ws_deliveries_request),
        correlation_id => unique_id("ack-correlation"), command_id => unique_id("ack-command"),
        actor_id => PlayerId, payload => Payload}),
    ok = send_masked_binary_frame(Socket, Envelope),
    {ok, Response} = slg_protocol_api:decode_envelope(recv_binary(Socket)),
    Response.

recv_http_headers(Socket, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            case gen_tcp:recv(Socket, 0, 5000) of
                {ok, Data} -> recv_http_headers(Socket, <<Acc/binary, Data/binary>>);
                Error -> Error
            end;
        _ -> {ok, Acc}
    end.

send_masked_binary_frame(Socket, Payload) ->
    Mask = crypto:strong_rand_bytes(4),
    Length = byte_size(Payload),
    Header = case Length of
        N when N < 126 -> <<16#82, 1:1, N:7>>;
        N when N =< 16#ffff -> <<16#82, 1:1, 126:7, N:16/unsigned-big>>;
        N -> <<16#82, 1:1, 127:7, N:64/unsigned-big>>
    end,
    gen_tcp:send(Socket, [Header, Mask, mask_payload(Payload, Mask)]).

mask_payload(Payload, <<M0, M1, M2, M3>>) ->
    MaskTuple = {M0, M1, M2, M3},
    list_to_binary([Byte bxor element((Index rem 4) + 1, MaskTuple)
        || {Byte, Index} <- lists:zip(binary_to_list(Payload),
            lists:seq(0, byte_size(Payload) - 1))]).

recv_binary(Socket) ->
    case recv_frame(Socket) of
        {binary, Payload} -> Payload;
        Other -> ct:fail({expected_binary_websocket_frame, Other})
    end.

recv_close(Socket) ->
    case recv_frame(Socket) of
        {close, _Payload} -> ok;
        Other -> ct:fail({expected_close_websocket_frame, Other})
    end.

recv_oversize_close(Socket) ->
    case recv_frame(Socket) of
        {close, _Payload} -> ok;
        {socket_error, {error, closed}} -> ok;
        Other -> ct:fail({expected_oversized_frame_close, Other})
    end.

recv_frame(Socket) ->
    case gen_tcp:recv(Socket, 2, 5000) of
        {ok, <<1:1, 0:3, Opcode:4, 0:1, Length0:7>>} ->
            {ok, Length} = recv_frame_length(Socket, Length0),
            {ok, Payload} = gen_tcp:recv(Socket, Length, 5000),
            case Opcode of
                2 -> {binary, Payload};
                8 -> {close, Payload};
                _ -> {unexpected_opcode, Opcode, Payload}
            end;
        Other -> {socket_error, Other}
    end.

recv_frame_length(_Socket, Length) when Length < 126 -> {ok, Length};
recv_frame_length(Socket, 126) ->
    case gen_tcp:recv(Socket, 2, 5000) of
        {ok, <<Length:16/unsigned-big>>} -> {ok, Length};
        Error -> Error
    end;
recv_frame_length(Socket, 127) ->
    case gen_tcp:recv(Socket, 8, 5000) of
        {ok, <<Length:64/unsigned-big>>} -> {ok, Length};
        Error -> Error
    end.

fixture() ->
    Base = fixture_base(),
    #{world_id => Base, account_id => Base + 1, player_id => Base + 2,
        city_id => Base + 3, create_world => true, city_x => 1, city_y => 1}.

world_fixture() ->
    Base = fixture_base(),
    #{world_id => 1, account_id => Base + 1, player_id => Base + 2,
        city_id => Base + 3, create_world => false, city_x => 1, city_y => 1}.

insert_fixture(#{world_id := WorldId, account_id := AccountId, player_id := PlayerId,
        city_id := CityId, create_world := CreateWorld, city_x := CityX, city_y := CityY}) ->
    Name = <<"s13ws-", (integer_to_binary(AccountId))/binary>>,
    case CreateWorld of
        true -> ok = slg_store_api:query(
            <<"INSERT INTO worlds (id, world_name, width, height) VALUES (?, ?, 64, 64)">>,
            [WorldId, Name]);
        false -> ok
    end,
    ok = slg_store_api:query(
        <<"INSERT INTO accounts (id, account_name, password_hash) VALUES (?, ?, ?)">>,
        [AccountId, Name, binary:copy(<<"x">>, 60)]),
    ok = slg_store_api:query(
        <<"INSERT INTO players (id, account_id, world_id, player_name, "
            "player_name_normalized) VALUES (?, ?, ?, ?, ?)">>,
        [PlayerId, AccountId, WorldId, Name, Name]),
    ok = slg_store_api:query(
        <<"INSERT INTO cities (id, player_id, world_id, city_name, x, y) "
            "VALUES (?, ?, ?, 'stage13-ws-city', ?, ?)">>,
        [CityId, PlayerId, WorldId, CityX, CityY]),
    lists:foreach(fun(Type) ->
        ok = slg_store_api:query(
            <<"INSERT INTO player_resources (player_id, resource_type, amount, capacity, "
                "rate_per_second, last_settled_at) VALUES (?, ?, 1000, 10000, 0, "
                "UTC_TIMESTAMP(6))">>, [PlayerId, Type])
    end, [<<"wood">>, <<"stone">>, <<"iron">>, <<"food">>]),
    ok.

enqueue_event(#{player_id := PlayerId}) ->
    enqueue_event(#{player_id => PlayerId}, task_payload(PlayerId), "ws-event").

enqueue_event(#{player_id := PlayerId}, Payload, Prefix) ->
    EventId = unique_id(Prefix),
    Event = #{event_id => EventId, aggregate_type => <<"task">>, aggregate_id => PlayerId,
        recipient_player_id => PlayerId, event_type => <<"task.changed.v1">>,
        correlation_id => unique_id("ws-correlation"),
        payload => Payload, payload_version => 1},
    {ok, ok} = slg_store_api:transaction(fun(Tx) ->
        case slg_store_api:enqueue_outbox(Tx, Event) of
            ok -> {ok, ok};
            {error, Reason} -> {error, Reason}
        end
    end),
    EventId.

task_payload(Index) -> #{task_id => unique_id("ws-task"),
    task_type => <<"stage13.test.v1">>, status => <<"pending">>, aggregate_id => Index}.

project_events(EventIds) ->
    Cycles = (length(EventIds) + 31) div 32,
    lists:foreach(fun(_) ->
        {ok, Summary} = slg_scheduler_api:run_outbox_once(),
        true = maps:get(projected, Summary) >= 1
    end, lists:seq(1, Cycles)),
    ok = eventually(fun() ->
        lists:all(fun(EventId) -> delivery_exists(EventId) end, EventIds)
    end, 5000),
    [delivery_id(EventId) || EventId <- EventIds].

delivery_exists(EventId) ->
    case slg_store_api:query(
            <<"SELECT COUNT(*) FROM websocket_deliveries WHERE event_id = ?">>, [EventId]) of
        {ok, _, [[1]]} -> true;
        _ -> false
    end.

delivery_id(EventId) ->
    {ok, _, [[DeliveryId]]} = slg_store_api:query(
        <<"SELECT delivery_id FROM websocket_deliveries WHERE event_id = ?">>, [EventId]),
    to_integer(DeliveryId).

delivery_acked(DeliveryId) ->
    case slg_store_api:query(
            <<"SELECT acked_at IS NOT NULL FROM websocket_deliveries WHERE delivery_id = ?">>,
            [DeliveryId]) of
        {ok, _, [[1]]} -> true;
        _ -> false
    end.

delivery_failed(DeliveryId) ->
    case slg_store_api:query(
            <<"SELECT failed_at IS NOT NULL, acked_at IS NOT NULL "
                "FROM websocket_deliveries WHERE delivery_id = ?">>, [DeliveryId]) of
        {ok, _, [[1, 0]]} -> true;
        _ -> false
    end.

expire_delivery(DeliveryId) ->
    slg_store_api:query(
        <<"UPDATE websocket_deliveries SET claim_until = "
            "IF(claim_owner IS NULL, NULL, "
            "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND)), next_attempt_at = "
            "DATE_SUB(UTC_TIMESTAMP(6), INTERVAL 1 SECOND) WHERE delivery_id = ?">>,
        [DeliveryId]).

cleanup_fixture(#{world_id := WorldId, account_id := AccountId, player_id := PlayerId,
        create_world := CreateWorld}) ->
    stop_player(PlayerId),
    _ = slg_store_api:query(
        <<"DELETE FROM websocket_deliveries WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(
        <<"DELETE FROM outbox_events WHERE recipient_player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(
        <<"DELETE FROM tasks WHERE aggregate_type = 'world_building' AND aggregate_id IN "
            "(SELECT id FROM world_buildings WHERE player_id = ?)">>, [PlayerId]),
    _ = slg_store_api:query(
        <<"DELETE FROM processed_commands WHERE owner_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(
        <<"DELETE FROM world_buildings WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM player_leases WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM player_resources WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM cities WHERE player_id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM players WHERE id = ?">>, [PlayerId]),
    _ = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]),
    case CreateWorld of
        true -> _ = slg_store_api:query(<<"DELETE FROM worlds WHERE id = ?">>, [WorldId]);
        false -> ok
    end,
    ok.

stop_player(PlayerId) ->
    ChildId = {slg_player_session, PlayerId},
    case global:whereis_name({slg_player, PlayerId}) of
        Pid when is_pid(Pid) ->
            _ = supervisor:terminate_child(slg_player_session_sup, ChildId),
            _ = supervisor:delete_child(slg_player_session_sup, ChildId),
            ok;
        undefined -> ok
    end.

eventually(Predicate, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    eventually_until(Predicate, Deadline, undefined).

eventually_until(Predicate, Deadline, _Last) ->
    Observation = try Predicate() catch Class:Reason -> {Class, Reason} end,
    case Observation of
        true -> ok;
        _ ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true -> {error, Observation};
                false -> receive after 50 -> ok end,
                    eventually_until(Predicate, Deadline, Observation)
            end
    end.

ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

workspace_root() -> find_workspace_root(filename:dirname(code:which(?MODULE))).

find_workspace_root(Directory) ->
    case filelib:is_regular(filename:join(Directory, "rebar.config")) of
        true -> Directory;
        false -> find_workspace_root(filename:dirname(Directory))
    end.

unique_id(Prefix) ->
    PrefixBin = unicode:characters_to_binary(Prefix),
    ShortPrefix = binary:part(PrefixBin, 0, min(8, byte_size(PrefixBin))),
    <<ShortPrefix/binary, $-,
        (binary:encode_hex(crypto:strong_rand_bytes(13), lowercase))/binary>>.

fixture_base() ->
    (erlang:system_time(microsecond) * 100 +
        erlang:unique_integer([positive, monotonic]) rem 100) * 10.

to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).

to_integer(Value) when is_integer(Value) -> Value;
to_integer(Value) when is_binary(Value) -> binary_to_integer(Value);
to_integer(Value) when is_list(Value) -> list_to_integer(Value).

safe_close(Socket) ->
    try gen_tcp:close(Socket) of
        _ -> ok
    catch
        _:_ -> ok
    end.
