-module(slg_protocol_api).

%% @doc 版本化 Protobuf envelope 与 payload 的唯一编解码入口。
%% 自动生成模块只负责 wire format，本层统一执行版本、字段边界、消息类型和帧大小校验。

-export([health/0, encode_envelope/1, decode_envelope/1,
    encode_payload/2, decode_payload/2, message_type/1]).

-define(SCHEMA_VERSION, 1).
-define(MAX_FRAME_BYTES, 65536).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_protocol}.

-spec encode_envelope(map()) -> {ok, binary()} | {error, map()}.
encode_envelope(Envelope0) when is_map(Envelope0) ->
    %% 先补全可选字段再校验，保证各调用方生成一致的 v1 envelope。
    Envelope = maps:merge(#{schema_version => ?SCHEMA_VERSION, correlation_id => <<>>,
        command_id => <<>>, actor_id => 0, payload => <<>>, sent_at_ms => 0}, Envelope0),
    case valid_envelope(Envelope) of
        true ->
            try slg_protocol_v1_pb:encode_msg(Envelope, 'Envelope') of
                Binary when byte_size(Binary) =< ?MAX_FRAME_BYTES -> {ok, Binary};
                _ -> failure(frame_too_large)
            catch
                _:_ -> failure(invalid_envelope)
            end;
        false -> failure(invalid_envelope)
    end;
encode_envelope(_Envelope) -> failure(invalid_envelope).

-spec decode_envelope(binary()) -> {ok, map()} | {error, map()}.
decode_envelope(Binary) when is_binary(Binary), byte_size(Binary) =< ?MAX_FRAME_BYTES ->
    try slg_protocol_v1_pb:decode_msg(Binary, 'Envelope') of
        Envelope0 ->
            Envelope = maps:merge(#{schema_version => 0, message_type => <<>>,
                correlation_id => <<>>, command_id => <<>>, actor_id => 0,
                payload => <<>>, sent_at_ms => 0}, Envelope0),
            case valid_envelope(Envelope) of
                %% 当前只接受精确 schema_version=1；未来版本需在此显式增加兼容分支。
                true -> {ok, Envelope};
                false -> failure(unsupported_or_invalid_envelope)
            end
    catch
        _:_ -> failure(invalid_protobuf)
    end;
decode_envelope(_Binary) -> failure(frame_too_large).

-spec encode_payload(atom(), map()) -> {ok, binary()} | {error, map()}.
encode_payload(Type, Payload) when is_map(Payload) ->
    with_message(Type, fun(Message) ->
        try slg_protocol_v1_pb:encode_msg(Payload, Message) of
            Binary when byte_size(Binary) =< ?MAX_FRAME_BYTES -> {ok, Binary};
            _ -> failure(payload_too_large)
        catch
            _:_ -> failure(invalid_payload)
        end
    end);
encode_payload(_Type, _Payload) -> failure(invalid_payload).

-spec decode_payload(atom(), binary()) -> {ok, map()} | {error, map()}.
decode_payload(Type, Binary) when is_binary(Binary), byte_size(Binary) =< ?MAX_FRAME_BYTES ->
    with_message(Type, fun(Message) ->
        try {ok, slg_protocol_v1_pb:decode_msg(Binary, Message)}
        catch _:_ -> failure(invalid_payload)
        end
    end);
decode_payload(_Type, _Binary) -> failure(payload_too_large).

-spec message_type(atom()) -> binary().
message_type(ws_auth_request) -> <<"ws.auth.request.v1">>;
message_type(ws_auth_response) -> <<"ws.auth.response.v1">>;
message_type(ping_request) -> <<"ping.request.v1">>;
message_type(pong_response) -> <<"pong.response.v1">>;
message_type(get_player_snapshot_request) -> <<"player.snapshot.request.v1">>;
message_type(player_snapshot_response) -> <<"player.snapshot.response.v1">>;
message_type(upgrade_city_building_request) -> <<"city.building.upgrade.request.v1">>;
message_type(upgrade_city_building_response) -> <<"city.building.upgrade.response.v1">>;
message_type(get_map_view_request) -> <<"map.view.request.v1">>;
message_type(get_map_view_response) -> <<"map.view.response.v1">>;
message_type(start_world_build_request) -> <<"world.build.start.request.v1">>;
message_type(start_world_build_response) -> <<"world.build.start.response.v1">>;
message_type(get_world_building_status_request) -> <<"world.build.status.request.v1">>;
message_type(get_world_building_status_response) -> <<"world.build.status.response.v1">>;
message_type(start_march_request) -> <<"world.march.start.request.v1">>;
message_type(start_march_response) -> <<"world.march.start.response.v1">>;
message_type(get_march_status_request) -> <<"world.march.status.request.v1">>;
message_type(get_march_status_response) -> <<"world.march.status.response.v1">>;
message_type(get_task_status_request) -> <<"world.task.status.request.v1">>;
message_type(get_task_status_response) -> <<"world.task.status.response.v1">>;
message_type(march_changed) -> <<"march.changed.v1">>;
message_type(tile_changed) -> <<"tile.changed.v1">>;
message_type(task_changed) -> <<"task.changed.v1">>;
message_type(session_replaced) -> <<"session.replaced.v1">>;
message_type(ws_delivery) -> <<"ws.delivery.v1">>;
message_type(ack_ws_deliveries_request) -> <<"ws.delivery.ack.request.v1">>;
message_type(ack_ws_deliveries_response) -> <<"ws.delivery.ack.response.v1">>;
message_type(error_response) -> <<"error.response.v1">>.

-spec with_message(atom(), fun((atom()) -> term())) -> term().
with_message(ws_auth_request, Fun) -> Fun('WsAuthRequest');
with_message(ws_auth_response, Fun) -> Fun('WsAuthResponse');
with_message(ping_request, Fun) -> Fun('PingRequest');
with_message(pong_response, Fun) -> Fun('PongResponse');
with_message(get_player_snapshot_request, Fun) -> Fun('GetPlayerSnapshotRequest');
with_message(player_snapshot_response, Fun) -> Fun('PlayerSnapshotResponse');
with_message(upgrade_city_building_request, Fun) -> Fun('UpgradeCityBuildingRequest');
with_message(upgrade_city_building_response, Fun) -> Fun('UpgradeCityBuildingResponse');
with_message(get_map_view_request, Fun) -> Fun('GetMapViewRequest');
with_message(get_map_view_response, Fun) -> Fun('GetMapViewResponse');
with_message(start_world_build_request, Fun) -> Fun('StartWorldBuildRequest');
with_message(start_world_build_response, Fun) -> Fun('StartWorldBuildResponse');
with_message(get_world_building_status_request, Fun) -> Fun('GetWorldBuildingStatusRequest');
with_message(get_world_building_status_response, Fun) -> Fun('GetWorldBuildingStatusResponse');
with_message(start_march_request, Fun) -> Fun('StartMarchRequest');
with_message(start_march_response, Fun) -> Fun('StartMarchResponse');
with_message(get_march_status_request, Fun) -> Fun('GetMarchStatusRequest');
with_message(get_march_status_response, Fun) -> Fun('GetMarchStatusResponse');
with_message(get_task_status_request, Fun) -> Fun('GetTaskStatusRequest');
with_message(get_task_status_response, Fun) -> Fun('GetTaskStatusResponse');
with_message(march_changed, Fun) -> Fun('MarchChanged');
with_message(tile_changed, Fun) -> Fun('TileChanged');
with_message(task_changed, Fun) -> Fun('TaskChanged');
with_message(session_replaced, Fun) -> Fun('SessionReplaced');
with_message(ws_delivery, Fun) -> Fun('WsDelivery');
with_message(ack_ws_deliveries_request, Fun) -> Fun('AckWsDeliveriesRequest');
with_message(ack_ws_deliveries_response, Fun) -> Fun('AckWsDeliveriesResponse');
with_message(error_response, Fun) -> Fun('ErrorResponse');
with_message(_Type, _Fun) -> failure(unknown_message_type).

-spec valid_envelope(map()) -> boolean().
valid_envelope(#{schema_version := ?SCHEMA_VERSION, message_type := MessageType,
        correlation_id := CorrelationId, command_id := CommandId, actor_id := ActorId,
        payload := Payload, sent_at_ms := SentAt}) ->
    valid_binary(MessageType, 1, 128) andalso
    valid_binary(CorrelationId, 0, 64) andalso
    valid_binary(CommandId, 0, 64) andalso
    is_integer(ActorId) andalso ActorId >= 0 andalso
    is_binary(Payload) andalso byte_size(Payload) =< ?MAX_FRAME_BYTES andalso
    is_integer(SentAt) andalso SentAt >= 0;
valid_envelope(_Envelope) -> false.

-spec valid_binary(term(), non_neg_integer(), pos_integer()) -> boolean().
valid_binary(Value, Min, Max) ->
    is_binary(Value) andalso byte_size(Value) >= Min andalso byte_size(Value) =< Max.

-spec failure(atom()) -> {error, map()}.
failure(Code) -> {error, #{class => validation, code => Code, retryable => false}}.
