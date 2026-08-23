-module(slg_gateway_delivery_codec).

%% @doc 将 MySQL delivery 的白名单 JSON 投影为已发布领域 Protobuf，再封装为 WsDelivery。
%% 任意缺字段、类型漂移、未知 event type 或 64 KiB 超限都属于可隔离的永久坏 payload。

-export([encode/1]).

-spec encode(map()) -> {ok, binary()} | {error, {permanent, atom()}}.
encode(#{delivery_id := DeliveryId, player_id := PlayerId,
        event_id := EventId, event_type := SourceType, correlation_id := CorrelationId,
        payload := Payload, payload_version := PayloadVersion, occurred_at := OccurredAt}) ->
    case encode_event(SourceType, Payload) of
        {ok, WireType, EventPayload} ->
            Wrapper = #{delivery_id => DeliveryId, event_id => EventId,
                event_type => WireType, correlation_id => CorrelationId,
                payload => EventPayload, payload_version => PayloadVersion,
                occurred_at => OccurredAt},
            case slg_protocol_api:encode_payload(ws_delivery, Wrapper) of
                {ok, WrapperPayload} ->
                    Envelope = #{message_type => slg_protocol_api:message_type(ws_delivery),
                        correlation_id => CorrelationId, command_id => <<>>,
                        actor_id => PlayerId, payload => WrapperPayload,
                        sent_at_ms => erlang:system_time(millisecond)},
                    encode_envelope(Envelope);
                {error, Error} -> permanent(Error)
            end;
        {error, _} = Error -> Error
    end;
encode(_Delivery) -> {error, {permanent, invalid_delivery}}.

-spec encode_event(binary(), map()) ->
    {ok, binary(), binary()} | {error, {permanent, atom()}}.
encode_event(<<"march.started.v1">>, Payload) ->
    encode_march(Payload, arrival_task_id);
encode_event(<<"march.arrived.v1">>, Payload) ->
    encode_march(Payload, source_confirm_task_id);
encode_event(<<"march.completed.v1">>, Payload) ->
    encode_march(Payload, none);
encode_event(<<"tile.changed.v1">>, Payload) ->
    encode_known(tile_changed, <<"tile.changed.v1">>, Payload,
        [world_id, x, y, building_id, building_state, task_id]);
encode_event(<<"task.changed.v1">>, Payload) ->
    encode_known(task_changed, <<"task.changed.v1">>, Payload,
        [task_id, task_type, status, aggregate_id]);
encode_event(_SourceType, _Payload) -> {error, {permanent, unsupported_event_type}}.

-spec encode_march(map(), arrival_task_id | source_confirm_task_id | none) ->
    {ok, binary(), binary()} | {error, {permanent, atom()}}.
encode_march(Payload, TaskKey) ->
    Keys = [march_id, troop_id, world_id, state],
    case project(Payload, Keys) of
        {ok, Base} ->
            WithPosition = Base#{x => optional(Payload, x, 0), y => optional(Payload, y, 0)},
            TaskId = case TaskKey of none -> <<>>; _ -> optional(Payload, TaskKey, <<>>) end,
            encode_known_map(march_changed, <<"march.changed.v1">>,
                WithPosition#{task_id => TaskId});
        {error, _} = Error -> Error
    end.

-spec encode_known(atom(), binary(), map(), [atom()]) ->
    {ok, binary(), binary()} | {error, {permanent, atom()}}.
encode_known(Type, WireType, Payload, Keys) ->
    case project(Payload, Keys) of
        {ok, Projected} -> encode_known_map(Type, WireType, Projected);
        {error, _} = Error -> Error
    end.

-spec encode_known_map(atom(), binary(), map()) ->
    {ok, binary(), binary()} | {error, {permanent, atom()}}.
encode_known_map(Type, WireType, Projected) ->
    case slg_protocol_api:encode_payload(Type, Projected) of
        {ok, Binary} -> {ok, WireType, Binary};
        {error, Error} -> permanent(Error)
    end.

-spec project(map(), [atom()]) -> {ok, map()} | {error, {permanent, atom()}}.
project(Payload, Keys) when is_map(Payload) ->
    try
        Projected = maps:from_list([{Key, required(Payload, Key)} || Key <- Keys]),
        case valid_projected(Projected) of
            true -> {ok, Projected};
            false -> {error, {permanent, invalid_event_payload}}
        end
    catch throw:missing_field -> {error, {permanent, invalid_event_payload}}
    end;
project(_Payload, _Keys) -> {error, {permanent, invalid_event_payload}}.

-spec required(map(), atom()) -> term().
required(Map, Key) ->
    case maps:find(Key, Map) of
        {ok, Value} -> Value;
        error ->
            case maps:find(atom_to_binary(Key), Map) of
                {ok, Value} -> Value;
                error -> throw(missing_field)
            end
    end.

-spec optional(map(), atom(), term()) -> term().
optional(Map, Key, Default) ->
    case maps:find(Key, Map) of
        {ok, Value} -> Value;
        error -> maps:get(atom_to_binary(Key), Map, Default)
    end.

%% Protobuf encoder 会校验最终 wire 类型；这里先拒绝 JSON null、嵌套 map/list 等明显漂移。
-spec valid_projected(map()) -> boolean().
valid_projected(Map) -> lists:all(fun({_Key, Value}) ->
    is_binary(Value) orelse (is_integer(Value) andalso Value >= 0)
end, maps:to_list(Map)).

-spec encode_envelope(map()) -> {ok, binary()} | {error, {permanent, atom()}}.
encode_envelope(Envelope) ->
    case slg_protocol_api:encode_envelope(Envelope) of
        {ok, Binary} -> {ok, Binary};
        {error, Error} -> permanent(Error)
    end.

-spec permanent(term()) -> {error, {permanent, atom()}}.
permanent(#{code := Code}) when is_atom(Code) -> {error, {permanent, Code}};
permanent(_Error) -> {error, {permanent, invalid_event_payload}}.
