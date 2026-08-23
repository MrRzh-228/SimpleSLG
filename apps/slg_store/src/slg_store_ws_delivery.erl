-module(slg_store_ws_delivery).

%% @doc WebSocket delivery 的 MySQL 权威 adapter。
%%
%% outbox 投影先从锁定的权威行读取 payload，再在同一事务中幂等创建 delivery 并执行
%% claim fencing ACK；调用方不能注入或改写事件内容。发送 claim 只抑制并发投递，最终
%% client ACK 按已认证 player_id 校验，因此断线、claim 过期和重复 ACK 都不会丢事件。

-export([project/2, claim/3, release/3, fail/3, ack/2, health/0,
    backoff_seconds/2, validate_claim/3, validate_ack/2]).

-define(MAX_BATCH_SIZE, 1000).
-define(MAX_ACK_SIZE, 32).
-define(MAX_BACKOFF_SECONDS, 300).

-spec project(binary(), binary()) -> {ok, map()} | {error, map()}.
project(EventId, OwnerId) when is_binary(EventId), byte_size(EventId) > 0,
        byte_size(EventId) =< 36, is_binary(OwnerId), byte_size(OwnerId) > 0,
        byte_size(OwnerId) =< 255 ->
    case slg_store_api:transaction(fun(Tx) -> project_tx(Tx, EventId, OwnerId) end) of
        {ok, Result} -> {ok, Result};
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} -> {error, delivery_error(internal, ws_delivery_project_failed, true)}
    end;
project(_EventId, _OwnerId) ->
    {error, delivery_error(validation, invalid_ws_delivery_projection, false)}.

-spec claim(binary(), pos_integer(), pos_integer()) -> {ok, [map()]} | {error, map()}.
claim(OwnerId, LeaseSeconds, Limit) ->
    case validate_claim(OwnerId, LeaseSeconds, Limit) of
        ok ->
            case slg_store_api:transaction(fun(Tx) ->
                    claim_tx(Tx, OwnerId, LeaseSeconds, Limit)
                end) of
                {ok, Deliveries} -> {ok, Deliveries};
                {error, Error} when is_map(Error) -> {error, Error};
                {error, _Reason} ->
                    {error, delivery_error(internal, ws_delivery_claim_failed, true)}
            end;
        {error, Error} -> {error, Error}
    end.

-spec release(pos_integer(), binary(), term()) -> {ok, pending | acked | failed} |
    {error, map()}.
release(DeliveryId, OwnerId, Reason) -> transition_claim(DeliveryId, OwnerId, Reason, retry).

-spec fail(pos_integer(), binary(), term()) -> {ok, failed | acked} | {error, map()}.
fail(DeliveryId, OwnerId, Reason) -> transition_claim(DeliveryId, OwnerId, Reason, fail).

-spec ack(pos_integer(), [pos_integer()]) -> {ok, map()} | {error, map()}.
ack(PlayerId, DeliveryIds) ->
    case validate_ack(PlayerId, DeliveryIds) of
        {ok, UniqueIds} ->
            case slg_store_api:transaction(fun(Tx) -> ack_tx(Tx, PlayerId, UniqueIds) end) of
                {ok, Result} -> {ok, Result};
                {error, Error} when is_map(Error) -> {error, Error};
                {error, _Reason} ->
                    {error, delivery_error(internal, ws_delivery_ack_failed, true)}
            end;
        {error, Error} -> {error, Error}
    end.

-spec health() -> map() | {error, map()}.
health() ->
    Sql = <<"SELECT COUNT(*), "
        "COALESCE(TIMESTAMPDIFF(SECOND, MIN(created_at), UTC_TIMESTAMP(6)), 0) "
        "FROM websocket_deliveries WHERE acked_at IS NULL AND failed_at IS NULL">>,
    case slg_store_api:query(Sql, []) of
        {ok, _Columns, [[Pending, OldestSeconds]]} ->
            #{pending => to_integer(Pending), oldest_pending_seconds => to_integer(OldestSeconds)};
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_health_failed, true)}
    end.

-spec backoff_seconds(pos_integer(), pos_integer()) -> pos_integer().
backoff_seconds(Attempts, Maximum) when is_integer(Attempts), Attempts > 0,
        is_integer(Maximum), Maximum > 0 ->
    min(1 bsl min(Attempts - 1, 30), Maximum).

-spec validate_claim(term(), term(), term()) -> ok | {error, map()}.
validate_claim(OwnerId, LeaseSeconds, Limit) when is_binary(OwnerId),
        byte_size(OwnerId) > 0, byte_size(OwnerId) =< 255,
        is_integer(LeaseSeconds), LeaseSeconds > 0, LeaseSeconds =< 3600,
        is_integer(Limit), Limit > 0, Limit =< ?MAX_BATCH_SIZE -> ok;
validate_claim(_OwnerId, _LeaseSeconds, _Limit) ->
    {error, delivery_error(validation, invalid_ws_delivery_claim, false)}.

-spec validate_ack(term(), term()) -> {ok, [pos_integer()]} | {error, map()}.
validate_ack(PlayerId, DeliveryIds) when is_integer(PlayerId), PlayerId > 0,
        is_list(DeliveryIds), DeliveryIds =/= [], length(DeliveryIds) =< ?MAX_ACK_SIZE ->
    case lists:all(fun(Id) -> is_integer(Id) andalso Id > 0 end, DeliveryIds) of
        true -> {ok, lists:usort(DeliveryIds)};
        false -> {error, delivery_error(validation, invalid_ws_delivery_ack, false)}
    end;
validate_ack(_PlayerId, _DeliveryIds) ->
    {error, delivery_error(validation, invalid_ws_delivery_ack, false)}.

-spec project_tx(slg_store_api:tx(), binary(), binary()) -> {ok, map()} | {error, map()}.
project_tx(Tx, EventId, OwnerId) ->
    Sql = <<"SELECT recipient_player_id, event_type, correlation_id, CAST(payload AS CHAR), "
        "payload_version, occurred_at, published_at IS NOT NULL, failed_at IS NOT NULL, "
        "claim_owner, claim_until > SYSDATE(6) FROM outbox_events "
        "WHERE event_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [EventId]) of
        {ok, _Columns, [[null, _Type, _Correlation, _Payload, _Version, _Occurred,
                _Published, _Failed, _ClaimOwner, _ClaimValid]]} ->
            {error, delivery_error(validation, outbox_not_ws_target, false)};
        {ok, _Columns, [[PlayerId, _EventType, _CorrelationId, _Payload, _PayloadVersion,
                _OccurredAt, 1, _Failed, _ClaimOwner, _ClaimValid]]} ->
            existing_projection(Tx, EventId, to_integer(PlayerId));
        {ok, _Columns, [[_PlayerId, _EventType, _CorrelationId, _Payload, _PayloadVersion,
                _OccurredAt, 0, 1, _ClaimOwner, _ClaimValid]]} ->
            {error, delivery_error(conflict, outbox_failed, false)};
        {ok, _Columns, [[PlayerId0, EventType0, CorrelationId0, Payload0, PayloadVersion0,
                OccurredAt, 0, 0, OwnerId, 1]]} ->
            PlayerId = to_integer(PlayerId0),
            case insert_projection(Tx, EventId, PlayerId, EventType0, CorrelationId0,
                    Payload0, PayloadVersion0, OccurredAt) of
                {ok, DeliveryId} -> finalize_projection(Tx, EventId, OwnerId,
                    DeliveryId, PlayerId, EventType0);
                {error, Error} -> {error, Error}
            end;
        {ok, _Columns, [[_PlayerId, _EventType, _CorrelationId, _Payload, _PayloadVersion,
                _OccurredAt, 0, 0, _OtherOwner, 0]]} ->
            {error, delivery_error(not_owner, outbox_claim_expired, true)};
        {ok, _Columns, [[_PlayerId, _EventType, _CorrelationId, _Payload, _PayloadVersion,
                _OccurredAt, 0, 0, _OtherOwner, 1]]} ->
            {error, delivery_error(not_owner, outbox_not_claimed, true)};
        {ok, _Columns, []} ->
            {error, delivery_error(conflict, outbox_not_found, false)};
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, outbox_projection_lookup_failed, true)}
    end.

-spec insert_projection(slg_store_api:tx(), binary(), pos_integer(), term(), term(), term(),
    term(), term()) -> {ok, pos_integer()} | {error, map()}.
insert_projection(Tx, EventId, PlayerId, EventType, CorrelationId, Payload, PayloadVersion,
        OccurredAt) ->
    Sql = <<"INSERT INTO websocket_deliveries "
        "(event_id, player_id, event_type, correlation_id, payload, payload_version, "
        "occurred_at, next_attempt_at) VALUES (?, ?, ?, ?, ?, ?, ?, UTC_TIMESTAMP(6)) "
        "ON DUPLICATE KEY UPDATE delivery_id = LAST_INSERT_ID(delivery_id)">>,
    Params = [EventId, PlayerId, to_binary(EventType), to_binary(CorrelationId),
        to_binary(Payload), to_integer(PayloadVersion), OccurredAt],
    case slg_store_api:query(Tx, Sql, Params) of
        ok ->
            case slg_store_api:query(Tx, <<"SELECT LAST_INSERT_ID()">>, []) of
                {ok, _Columns, [[DeliveryId]]} -> {ok, to_integer(DeliveryId)};
                {error, Error} when is_map(Error) -> {error, Error};
                _ -> {error, delivery_error(internal, ws_delivery_id_failed, true)}
            end;
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_insert_failed, true)}
    end.

-spec finalize_projection(slg_store_api:tx(), binary(), binary(), pos_integer(),
    pos_integer(), term()) -> {ok, map()} | {error, map()}.
finalize_projection(Tx, EventId, OwnerId, DeliveryId, PlayerId, EventType) ->
    Sql = <<"UPDATE outbox_events SET published_at = UTC_TIMESTAMP(6), "
        "claim_owner = NULL, claim_until = NULL, last_error = NULL "
        "WHERE event_id = ? AND recipient_player_id = ? AND published_at IS NULL "
        "AND failed_at IS NULL AND claim_owner = ? AND claim_until > SYSDATE(6)">>,
    case fenced_update(Tx, Sql, [EventId, PlayerId, OwnerId]) of
        ok -> {ok, projection_result(projected, DeliveryId, EventId, PlayerId, EventType)};
        stale -> {error, delivery_error(not_owner, outbox_claim_expired, true)};
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} ->
            {error, delivery_error(internal, outbox_projection_ack_failed, true)}
    end.

-spec existing_projection(slg_store_api:tx(), binary(), pos_integer()) ->
    {ok, map()} | {error, map()}.
existing_projection(Tx, EventId, PlayerId) ->
    Sql = <<"SELECT delivery_id, event_type FROM websocket_deliveries "
        "WHERE event_id = ? AND player_id = ?">>,
    case slg_store_api:query(Tx, Sql, [EventId, PlayerId]) of
        {ok, _Columns, [[DeliveryId, EventType]]} ->
            {ok, projection_result(already_projected, to_integer(DeliveryId), EventId,
                PlayerId, EventType)};
        {ok, _Columns, []} ->
            {error, delivery_error(conflict, published_outbox_missing_delivery, false)};
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_lookup_failed, true)}
    end.

-spec projection_result(projected | already_projected, pos_integer(), binary(),
    pos_integer(), term()) -> map().
projection_result(Outcome, DeliveryId, EventId, PlayerId, EventType) ->
    #{outcome => Outcome, delivery_id => DeliveryId, event_id => EventId,
        player_id => PlayerId, event_type => to_binary(EventType)}.

-spec claim_tx(slg_store_api:tx(), binary(), pos_integer(), pos_integer()) ->
    {ok, [map()]} | {error, map()}.
claim_tx(Tx, OwnerId, LeaseSeconds, Limit) ->
    Select = <<"SELECT delivery_id, event_id, player_id, event_type, correlation_id, "
        "CAST(payload AS CHAR), payload_version, "
        "CAST(UNIX_TIMESTAMP(occurred_at) AS UNSIGNED), attempts "
        "FROM websocket_deliveries WHERE acked_at IS NULL AND failed_at IS NULL "
        "AND next_attempt_at <= UTC_TIMESTAMP(6) "
        "AND (claim_until IS NULL OR claim_until <= UTC_TIMESTAMP(6)) "
        "ORDER BY next_attempt_at, delivery_id LIMIT ? FOR UPDATE SKIP LOCKED">>,
    case slg_store_api:query(Tx, Select, [Limit]) of
        {ok, _Columns, Rows} -> claim_rows(Tx, rows_to_deliveries(Rows, OwnerId),
            LeaseSeconds, []);
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_claim_scan_failed, true)}
    end.

-spec claim_rows(slg_store_api:tx(), [map()], pos_integer(), [map()]) ->
    {ok, [map()]} | {error, map()}.
claim_rows(_Tx, [], _LeaseSeconds, Acc) -> {ok, lists:reverse(Acc)};
claim_rows(Tx, [Delivery | Rest], LeaseSeconds, Acc) ->
    Sql = <<"UPDATE websocket_deliveries SET claim_owner = ?, "
        "claim_until = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), attempts = attempts + 1 "
        "WHERE delivery_id = ? AND acked_at IS NULL AND failed_at IS NULL "
        "AND (claim_until IS NULL OR claim_until <= UTC_TIMESTAMP(6))">>,
    case fenced_update(Tx, Sql, [maps:get(claim_owner, Delivery), LeaseSeconds,
            maps:get(delivery_id, Delivery)]) of
        ok -> claim_rows(Tx, Rest, LeaseSeconds,
            [Delivery#{attempts := maps:get(attempts, Delivery) + 1} | Acc]);
        stale -> {error, delivery_error(not_owner, ws_delivery_claim_race, true)};
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} ->
            {error, delivery_error(internal, ws_delivery_claim_update_failed, true)}
    end.

-spec rows_to_deliveries([[term()]], binary()) -> [map()].
rows_to_deliveries(Rows, OwnerId) -> [
    #{delivery_id => to_integer(DeliveryId), event_id => to_binary(EventId),
        player_id => to_integer(PlayerId), event_type => to_binary(EventType),
        correlation_id => to_binary(CorrelationId), payload => decode_payload(Payload),
        payload_version => to_integer(PayloadVersion),
        occurred_at => to_integer(OccurredAt), attempts => to_integer(Attempts),
        claim_owner => OwnerId}
    || [DeliveryId, EventId, PlayerId, EventType, CorrelationId, Payload, PayloadVersion,
        OccurredAt, Attempts] <- Rows].

-spec transition_claim(pos_integer(), binary(), term(), retry | fail) ->
    {ok, pending | failed | acked} | {error, map()}.
transition_claim(DeliveryId, OwnerId, Reason, Mode) when is_integer(DeliveryId), DeliveryId > 0,
        is_binary(OwnerId), byte_size(OwnerId) > 0, byte_size(OwnerId) =< 255 ->
    ErrorText = error_text(Reason),
    case slg_store_api:transaction(fun(Tx) ->
            transition_claim_tx(Tx, DeliveryId, OwnerId, ErrorText, Mode)
        end) of
        {ok, Result} -> {ok, Result};
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} ->
            {error, delivery_error(internal, ws_delivery_transition_failed, true)}
    end;
transition_claim(_DeliveryId, _OwnerId, _Reason, _Mode) ->
    {error, delivery_error(validation, invalid_ws_delivery_transition, false)}.

-spec transition_claim_tx(slg_store_api:tx(), pos_integer(), binary(), binary(), retry | fail) ->
    {ok, pending | failed | acked} | {error, map()}.
transition_claim_tx(Tx, DeliveryId, OwnerId, ErrorText, Mode) ->
    Sql = <<"SELECT acked_at IS NOT NULL, failed_at IS NOT NULL, claim_owner, "
        "claim_until > SYSDATE(6), attempts FROM websocket_deliveries "
        "WHERE delivery_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [DeliveryId]) of
        {ok, _Columns, [[1, _Failed, _ClaimOwner, _ClaimValid, _Attempts]]} -> {ok, acked};
        {ok, _Columns, [[0, 1, _ClaimOwner, _ClaimValid, _Attempts]]} -> {ok, failed};
        {ok, _Columns, [[0, 0, OwnerId, 1, Attempts]]} ->
            apply_transition(Tx, DeliveryId, OwnerId, ErrorText, to_integer(Attempts), Mode);
        {ok, _Columns, [[0, 0, _ClaimOwner, 0, _Attempts]]} ->
            {error, delivery_error(not_owner, ws_delivery_claim_expired, true)};
        {ok, _Columns, [[0, 0, _ClaimOwner, 1, _Attempts]]} ->
            {error, delivery_error(not_owner, ws_delivery_not_claimed, true)};
        {ok, _Columns, []} ->
            {error, delivery_error(conflict, ws_delivery_not_found, false)};
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_transition_lookup_failed, true)}
    end.

-spec apply_transition(slg_store_api:tx(), pos_integer(), binary(), binary(),
    non_neg_integer(), retry | fail) -> {ok, pending | failed} | {error, map()}.
apply_transition(Tx, DeliveryId, OwnerId, ErrorText, Attempts, retry) ->
    Delay = backoff_seconds(max(1, Attempts), ?MAX_BACKOFF_SECONDS),
    Sql = <<"UPDATE websocket_deliveries SET next_attempt_at = "
        "TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), claim_owner = NULL, "
        "claim_until = NULL, last_error = ? WHERE delivery_id = ? AND acked_at IS NULL "
        "AND failed_at IS NULL AND claim_owner = ? AND claim_until > SYSDATE(6)">>,
    transition_update(Tx, Sql, [Delay, ErrorText, DeliveryId, OwnerId], pending);
apply_transition(Tx, DeliveryId, OwnerId, ErrorText, _Attempts, fail) ->
    Sql = <<"UPDATE websocket_deliveries SET failed_at = UTC_TIMESTAMP(6), "
        "claim_owner = NULL, claim_until = NULL, last_error = ? "
        "WHERE delivery_id = ? AND acked_at IS NULL AND failed_at IS NULL "
        "AND claim_owner = ? AND claim_until > SYSDATE(6)">>,
    transition_update(Tx, Sql, [ErrorText, DeliveryId, OwnerId], failed).

-spec transition_update(slg_store_api:tx(), iodata(), [term()], pending | failed) ->
    {ok, pending | failed} | {error, map()}.
transition_update(Tx, Sql, Params, Result) ->
    case fenced_update(Tx, Sql, Params) of
        ok -> {ok, Result};
        stale -> {error, delivery_error(not_owner, ws_delivery_claim_expired, true)};
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} ->
            {error, delivery_error(internal, ws_delivery_transition_update_failed, true)}
    end.

-spec ack_tx(slg_store_api:tx(), pos_integer(), [pos_integer()]) ->
    {ok, map()} | {error, map()}.
ack_tx(Tx, PlayerId, DeliveryIds) ->
    Placeholders = placeholders(length(DeliveryIds)),
    Select = iolist_to_binary([<<"SELECT delivery_id, player_id, acked_at IS NOT NULL, "
        "failed_at IS NOT NULL FROM websocket_deliveries WHERE delivery_id IN (">>,
        Placeholders, <<") FOR UPDATE">>]),
    case slg_store_api:query(Tx, Select, DeliveryIds) of
        {ok, _Columns, Rows} when length(Rows) =/= length(DeliveryIds) ->
            {error, delivery_error(conflict, ws_delivery_not_found, false)};
        {ok, _Columns, Rows} -> validate_ack_rows(Tx, PlayerId, DeliveryIds, Rows);
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_ack_lookup_failed, true)}
    end.

-spec validate_ack_rows(slg_store_api:tx(), pos_integer(), [pos_integer()], [[term()]]) ->
    {ok, map()} | {error, map()}.
validate_ack_rows(Tx, PlayerId, DeliveryIds, Rows) ->
    case lists:any(fun([_Id, RowPlayerId, _Acked, _Failed]) ->
            to_integer(RowPlayerId) =/= PlayerId end, Rows) of
        true -> {error, delivery_error(forbidden, ws_delivery_wrong_player, false)};
        false ->
            case lists:any(fun([_Id, _RowPlayerId, Acked, Failed]) ->
                    Acked =:= 0 andalso Failed =:= 1 end, Rows) of
                true -> {error, delivery_error(conflict, ws_delivery_failed, false)};
                false -> ack_rows(Tx, PlayerId, DeliveryIds, Rows)
            end
    end.

-spec ack_rows(slg_store_api:tx(), pos_integer(), [pos_integer()], [[term()]]) ->
    {ok, map()} | {error, map()}.
ack_rows(Tx, PlayerId, DeliveryIds, Rows) ->
    Placeholders = placeholders(length(DeliveryIds)),
    Sql = iolist_to_binary([<<"UPDATE websocket_deliveries SET acked_at = UTC_TIMESTAMP(6), "
        "claim_owner = NULL, claim_until = NULL, last_error = NULL WHERE player_id = ? "
        "AND delivery_id IN (">>, Placeholders,
        <<") AND acked_at IS NULL AND failed_at IS NULL">>]),
    case slg_store_api:query(Tx, Sql, [PlayerId | DeliveryIds]) of
        ok ->
            case row_count(Tx) of
                {ok, AckedCount} ->
                    AlreadyAcked = length([ok || [_Id, _Player, 1, _Failed] <- Rows]),
                    {ok, #{acked => AckedCount, already_acked => AlreadyAcked,
                        delivery_ids => DeliveryIds}};
                {error, Error} -> {error, Error}
            end;
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_ack_update_failed, true)}
    end.

-spec fenced_update(slg_store_api:tx(), iodata(), [term()]) ->
    ok | stale | {error, term()}.
fenced_update(Tx, Sql, Params) ->
    case slg_store_api:query(Tx, Sql, Params) of
        ok ->
            case row_count(Tx) of
                {ok, 1} -> ok;
                {ok, 0} -> stale;
                {ok, Count} -> {error, {unexpected_row_count, Count}};
                {error, Error} -> {error, Error}
            end;
        {error, Error} -> {error, Error}
    end.

-spec row_count(slg_store_api:tx()) -> {ok, non_neg_integer()} | {error, map()}.
row_count(Tx) ->
    case slg_store_api:query(Tx, <<"SELECT ROW_COUNT()">>, []) of
        {ok, _Columns, [[Count]]} -> {ok, to_integer(Count)};
        {error, Error} when is_map(Error) -> {error, Error};
        _ -> {error, delivery_error(internal, ws_delivery_row_count_failed, true)}
    end.

-spec placeholders(pos_integer()) -> iodata().
placeholders(Count) -> lists:join(<<",">>, lists:duplicate(Count, <<"?">>)).

-spec decode_payload(term()) -> map().
decode_payload(Value) when is_binary(Value) ->
    try json:decode(Value) of
        Map when is_map(Map) -> Map;
        _ -> #{}
    catch _:_ -> #{}
    end;
decode_payload(Value) when is_list(Value) -> decode_payload(unicode:characters_to_binary(Value));
decode_payload(_) -> #{}.

-spec error_text(term()) -> binary().
error_text(Value) when is_binary(Value) -> binary:part(Value, 0, min(byte_size(Value), 512));
error_text(Value) -> error_text(iolist_to_binary(io_lib:format("~p", [Value]))).

-spec delivery_error(atom(), term(), boolean()) -> map().
delivery_error(Class, Code, Retryable) ->
    #{class => Class, code => Code, retryable => Retryable}.

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value);
to_binary(Value) -> iolist_to_binary(io_lib:format("~p", [Value])).

-spec to_integer(term()) -> integer().
to_integer(Value) when is_integer(Value) -> Value;
to_integer(Value) when is_float(Value) -> trunc(Value);
to_integer(Value) when is_binary(Value) -> binary_to_integer(Value);
to_integer(Value) when is_list(Value) -> list_to_integer(Value).
