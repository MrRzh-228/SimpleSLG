-module(slg_store_outbox).

%% @doc 在领域事务内写入可靠事件。
%% 事件与权威状态同事务提交；接收者只有在自身持久副作用完成后才能确认 event_id。
%% pg 只是临时投递通道，未确认的 claim lease 到期后会重放同一事件。

-export([enqueue/2, validate/1, claim_pending/3, mark_published/2, retry/3,
    backoff_seconds/2]).

-spec enqueue(slg_store_api:tx(), map()) -> ok | {error, term()}.
enqueue(Tx, Event) ->
    case validate(Event) of
        ok ->
            %% 必须使用传入的 tx，禁止在此开启新连接，否则会破坏“状态与事件原子提交”。
            Payload = iolist_to_binary(json:encode(maps:get(payload, Event))),
            Sql = <<"INSERT INTO outbox_events "
                "(event_id, aggregate_type, aggregate_id, recipient_player_id, event_type, "
                "correlation_id, payload, payload_version, occurred_at, next_attempt_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, "
                "UTC_TIMESTAMP(6), "
                "UTC_TIMESTAMP(6))">>,
            Params = [
                maps:get(event_id, Event),
                maps:get(aggregate_type, Event),
                maps:get(aggregate_id, Event),
                maps:get(recipient_player_id, Event, null),
                maps:get(event_type, Event),
                maps:get(correlation_id, Event),
                Payload,
                maps:get(payload_version, Event)
            ],
            case slg_store_api:query(Tx, Sql, Params) of
                ok -> ok;
                {error, Reason} -> {error, Reason}
            end;
        {error, Errors} ->
            {error, {invalid_outbox_event, Errors}}
    end.

-spec validate(term()) -> ok | {error, [atom()]}.
validate(Event) when is_map(Event) ->
    Checks = [
        {event_id, fun valid_identifier/1},
        {aggregate_type, fun valid_name/1},
        {aggregate_id, fun(Value) -> is_integer(Value) andalso Value > 0 end},
        {recipient_player_id, fun valid_recipient/1},
        {event_type, fun valid_name/1},
        {correlation_id, fun valid_correlation_id/1},
        {payload, fun is_map/1},
        {payload_version, fun(Value) -> is_integer(Value) andalso Value > 0 end}
    ],
    Errors = [Key || {Key, Validator} <- Checks,
        not Validator(case Key of
            recipient_player_id -> maps:get(Key, Event, null);
            _ -> maps:get(Key, Event, undefined)
        end)],
    case Errors of [] -> ok; _ -> {error, Errors} end;
validate(_Event) -> {error, [event]}.

%% @doc 原子领取一批待发布事件；claim 过期后可以由其他 scheduler 接管。
-spec claim_pending(binary(), pos_integer(), pos_integer()) -> {ok, [map()]} | {error, term()}.
claim_pending(OwnerId, LeaseSeconds, Limit) when is_binary(OwnerId), byte_size(OwnerId) > 0,
        byte_size(OwnerId) =< 255, is_integer(LeaseSeconds), LeaseSeconds > 0,
        LeaseSeconds =< 3600, is_integer(Limit), Limit > 0, Limit =< 1000 ->
    case slg_store_api:transaction(fun(Tx) -> claim_pending_tx(Tx, OwnerId,
            LeaseSeconds, Limit) end) of
        {ok, Events} -> {ok, Events};
        {error, Error} -> {error, Error}
    end;
claim_pending(_OwnerId, _LeaseSeconds, _Limit) ->
    {error, #{class => validation, code => invalid_outbox_claim, retryable => false}}.

-spec mark_published(binary(), binary()) -> ok | {error, map()}.
mark_published(EventId, OwnerId) when is_binary(EventId), is_binary(OwnerId) ->
    case slg_store_api:transaction(fun(Tx) -> mark_published_tx(Tx, EventId, OwnerId) end) of
        {ok, ok} -> ok;
        {ok, Reply} -> Reply;
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} -> {error, event_error(internal, outbox_publish_update_failed, true)}
    end;
mark_published(_EventId, _OwnerId) ->
    {error, event_error(validation, invalid_outbox_publish, false)}.

-spec retry(binary(), binary(), term()) -> {ok, pending | failed} | {error, map()}.
retry(EventId, OwnerId, Reason) when is_binary(EventId), is_binary(OwnerId) ->
    ErrorText = error_text(Reason),
    case slg_store_api:transaction(fun(Tx) -> retry_tx(Tx, EventId, OwnerId, ErrorText) end) of
        {ok, Reply} -> {ok, Reply};
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} -> {error, event_error(internal, outbox_retry_failed, true)}
    end;
retry(_EventId, _OwnerId, _Reason) ->
    {error, event_error(validation, invalid_outbox_retry, false)}.

-spec backoff_seconds(pos_integer(), pos_integer()) -> pos_integer().
backoff_seconds(Attempts, Maximum) when is_integer(Attempts), Attempts > 0,
        is_integer(Maximum), Maximum > 0 ->
    min(1 bsl min(Attempts - 1, 30), Maximum).

-spec claim_pending_tx(slg_store_api:tx(), binary(), pos_integer(), pos_integer()) ->
    {ok, [map()]} | {error, term()}.
claim_pending_tx(Tx, OwnerId, LeaseSeconds, Limit) ->
    Select = <<"SELECT id, event_id, aggregate_type, aggregate_id, recipient_player_id, event_type, "
        "correlation_id, CAST(payload AS CHAR), payload_version, attempts, max_attempts "
        "FROM outbox_events WHERE published_at IS NULL AND failed_at IS NULL "
        "AND next_attempt_at <= UTC_TIMESTAMP(6) "
        "AND (claim_until IS NULL OR claim_until <= UTC_TIMESTAMP(6)) "
        "ORDER BY next_attempt_at, id LIMIT ? FOR UPDATE SKIP LOCKED">>,
    case slg_store_api:query(Tx, Select, [Limit]) of
        {ok, _Columns, Rows} ->
            Events = [event_from_row(Row, OwnerId) || Row <- Rows],
            case claim_rows(Tx, Events, LeaseSeconds) of
                ok -> {ok, Events};
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason};
        _ -> {error, event_error(internal, outbox_claim_scan_failed, true)}
    end.

-spec claim_rows(slg_store_api:tx(), [map()], pos_integer()) -> ok | {error, term()}.
claim_rows(_Tx, [], _LeaseSeconds) -> ok;
claim_rows(Tx, [Event | Rest], LeaseSeconds) ->
    Sql = <<"UPDATE outbox_events SET claim_owner = ?, "
        "claim_until = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), "
        "attempts = attempts + 1 WHERE id = ?">>,
    case slg_store_api:query(Tx, Sql, [maps:get(claim_owner, Event), LeaseSeconds,
            maps:get(id, Event)]) of
        ok -> claim_rows(Tx, Rest, LeaseSeconds);
        {error, Reason} -> {error, Reason}
    end.

-spec mark_published_tx(slg_store_api:tx(), binary(), binary()) -> {ok, ok} | {error, map()}.
mark_published_tx(Tx, EventId, OwnerId) ->
    case load_claim(Tx, EventId) of
        {ok, #{published := true}} -> {ok, ok};
        {ok, #{published := false, claim_owner := OwnerId, claim_valid := true}} ->
            %% 与 task 完成一样，确认写入必须在 SQL 中重验租约，避免旧 relay 越权确认。
            Sql = <<"UPDATE outbox_events SET published_at = UTC_TIMESTAMP(6), "
                    "claim_owner = NULL, claim_until = NULL, last_error = NULL "
                    "WHERE event_id = ? AND published_at IS NULL AND failed_at IS NULL "
                    "AND claim_owner = ? AND claim_until > UTC_TIMESTAMP(6)">>,
            case fenced_update(Tx, Sql, [EventId, OwnerId]) of
                ok -> {ok, ok};
                stale -> {error, event_error(not_owner, outbox_claim_expired, true)};
                {error, Reason} -> {error, Reason}
            end;
        {ok, #{published := false, claim_valid := false}} ->
            {error, event_error(not_owner, outbox_claim_expired, true)};
        {ok, #{published := false}} ->
            {error, event_error(not_owner, outbox_not_claimed, true)};
        {error, Error} -> {error, Error}
    end.

%% mysql UPDATE 不返回受影响行数；同一事务内读取 ROW_COUNT 才能识别迟到 relay。
-spec fenced_update(slg_store_api:tx(), iodata(), [term()]) -> ok | stale | {error, term()}.
fenced_update(Tx, Sql, Params) ->
    case slg_store_api:query(Tx, Sql, Params) of
        ok ->
            case slg_store_api:query(Tx, <<"SELECT ROW_COUNT()">>, []) of
                {ok, _Columns, [[Count]]} when Count =:= 1; Count =:= <<"1">> -> ok;
                {ok, _Columns, [[Count]]} when Count =:= 0; Count =:= <<"0">> -> stale;
                {ok, _Columns, [[Count]]} -> {error, {unexpected_row_count, Count}};
                {error, Reason} -> {error, Reason};
                _ -> {error, outbox_update_count_failed}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec retry_tx(slg_store_api:tx(), binary(), binary(), binary()) ->
    {ok, pending | failed} | {error, map()}.
retry_tx(Tx, EventId, OwnerId, ErrorText) ->
    case load_claim(Tx, EventId) of
        {ok, #{published := true}} -> {ok, pending};
        {ok, #{failed := true}} -> {ok, failed};
        {ok, #{claim_owner := OwnerId, claim_valid := true,
                attempts := Attempts, max_attempts := MaxAttempts}} when Attempts >= MaxAttempts ->
            Sql = <<"UPDATE outbox_events SET failed_at = UTC_TIMESTAMP(6), "
                    "claim_owner = NULL, claim_until = NULL, last_error = ? "
                    "WHERE event_id = ? AND published_at IS NULL AND failed_at IS NULL "
                    "AND claim_owner = ? AND claim_until > UTC_TIMESTAMP(6)">>,
            case fenced_update(Tx, Sql, [ErrorText, EventId, OwnerId]) of
                ok -> {ok, failed};
                stale -> {error, event_error(not_owner, outbox_claim_expired, true)};
                {error, Reason} -> {error, Reason}
            end;
        {ok, #{claim_owner := OwnerId, claim_valid := true, attempts := Attempts}} ->
            Delay = backoff_seconds(Attempts, 300),
            Sql = <<"UPDATE outbox_events SET next_attempt_at = "
                    "TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), claim_owner = NULL, "
                    "claim_until = NULL, last_error = ? WHERE event_id = ? "
                    "AND published_at IS NULL AND failed_at IS NULL AND claim_owner = ? "
                    "AND claim_until > UTC_TIMESTAMP(6)">>,
            case fenced_update(Tx, Sql, [Delay, ErrorText, EventId, OwnerId]) of
                ok -> {ok, pending};
                stale -> {error, event_error(not_owner, outbox_claim_expired, true)};
                {error, Reason} -> {error, Reason}
            end;
        {ok, #{claim_valid := false}} ->
            {error, event_error(not_owner, outbox_claim_expired, true)};
        {ok, _Other} -> {error, event_error(not_owner, outbox_not_claimed, true)};
        {error, Error} -> {error, Error}
    end.

-spec load_claim(slg_store_api:tx(), binary()) -> {ok, map()} | {error, map()}.
load_claim(Tx, EventId) ->
    Sql = <<"SELECT published_at IS NOT NULL, failed_at IS NOT NULL, claim_owner, "
        "claim_until > UTC_TIMESTAMP(6), attempts, max_attempts "
        "FROM outbox_events WHERE event_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [EventId]) of
        {ok, _Columns, [[Published, Failed, Owner, ClaimValid, Attempts, MaxAttempts]]} ->
            {ok, #{published => Published =:= 1, failed => Failed =:= 1,
                claim_owner => nullable_binary(Owner), claim_valid => ClaimValid =:= 1,
                attempts => to_integer(Attempts), max_attempts => to_integer(MaxAttempts)}};
        {ok, _Columns, []} -> {error, event_error(conflict, outbox_not_found, false)};
        {error, Reason} -> {error, Reason};
        _ -> {error, event_error(internal, outbox_lookup_failed, true)}
    end.

-spec event_from_row(list(), binary()) -> map().
event_from_row([Id, EventId, AggregateType, AggregateId, RecipientPlayerId, EventType, CorrelationId,
        Payload, PayloadVersion, Attempts, MaxAttempts], OwnerId) ->
    #{id => to_integer(Id), event_id => to_binary(EventId),
        aggregate_type => to_binary(AggregateType), aggregate_id => to_integer(AggregateId),
        recipient_player_id => nullable_integer(RecipientPlayerId),
        event_type => to_binary(EventType), correlation_id => to_binary(CorrelationId),
        payload => decode_payload(Payload), payload_version => to_integer(PayloadVersion),
        attempts => to_integer(Attempts) + 1, max_attempts => to_integer(MaxAttempts),
        claim_owner => OwnerId}.

-spec decode_payload(term()) -> map().
decode_payload(Value) when is_binary(Value) ->
    try json:decode(Value) of
        Map when is_map(Map) -> Map;
        _ -> #{}
    catch
        _:_ -> #{}
    end;
decode_payload(Value) when is_list(Value) -> decode_payload(unicode:characters_to_binary(Value));
decode_payload(_) -> #{}.

-spec error_text(term()) -> binary().
error_text(Value) when is_binary(Value) -> binary:part(Value, 0, min(byte_size(Value), 512));
error_text(Value) -> error_text(iolist_to_binary(io_lib:format("~p", [Value]))).

-spec event_error(atom(), term(), boolean()) -> map().
event_error(Class, Code, Retryable) -> #{class => Class, code => Code, retryable => Retryable}.

-spec nullable_binary(term()) -> null | binary().
nullable_binary(null) -> null;
nullable_binary(undefined) -> null;
nullable_binary(Value) -> to_binary(Value).

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value);
to_binary(Value) -> iolist_to_binary(io_lib:format("~p", [Value])).

-spec to_integer(term()) -> integer().
to_integer(Value) when is_integer(Value) -> Value;
to_integer(Value) when is_float(Value) -> trunc(Value);
to_integer(Value) when is_binary(Value) -> binary_to_integer(Value);
to_integer(Value) when is_list(Value) -> list_to_integer(Value).

-spec valid_identifier(term()) -> boolean().
valid_identifier(Value) -> is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 36.

-spec valid_name(term()) -> boolean().
valid_name(Value) -> is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 128.

-spec valid_recipient(term()) -> boolean().
valid_recipient(null) -> true;
valid_recipient(Value) -> is_integer(Value) andalso Value > 0.

-spec valid_correlation_id(term()) -> boolean().
valid_correlation_id(Value) ->
    is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 64 andalso
        re:run(Value, <<"^[A-Za-z0-9._:-]+$">>, [{capture, none}]) =:= match.

-spec nullable_integer(term()) -> null | integer().
nullable_integer(null) -> null;
nullable_integer(undefined) -> null;
nullable_integer(Value) -> to_integer(Value).
