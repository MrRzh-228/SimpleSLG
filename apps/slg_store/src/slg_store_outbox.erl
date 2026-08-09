-module(slg_store_outbox).

%% @doc 在领域事务内写入可靠事件。
%% 事件与权威状态同事务提交；发布器可在事务外按 event_id 重试，correlation_id 用于跨服务追踪。

-export([enqueue/2, validate/1]).

-spec enqueue(slg_store_api:tx(), map()) -> ok | {error, term()}.
enqueue(Tx, Event) ->
    case validate(Event) of
        ok ->
            %% 必须使用传入的 tx，禁止在此开启新连接，否则会破坏“状态与事件原子提交”。
            Payload = iolist_to_binary(json:encode(maps:get(payload, Event))),
            Sql = <<"INSERT INTO outbox_events "
                "(event_id, aggregate_type, aggregate_id, event_type, correlation_id, payload, "
                "payload_version, occurred_at, next_attempt_at) VALUES (?, ?, ?, ?, ?, ?, ?, "
                "UTC_TIMESTAMP(6), "
                "UTC_TIMESTAMP(6))">>,
            Params = [
                maps:get(event_id, Event),
                maps:get(aggregate_type, Event),
                maps:get(aggregate_id, Event),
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
        {event_type, fun valid_name/1},
        {correlation_id, fun valid_correlation_id/1},
        {payload, fun is_map/1},
        {payload_version, fun(Value) -> is_integer(Value) andalso Value > 0 end}
    ],
    Errors = [Key || {Key, Validator} <- Checks,
        not Validator(maps:get(Key, Event, undefined))],
    case Errors of [] -> ok; _ -> {error, Errors} end;
validate(_Event) -> {error, [event]}.

-spec valid_identifier(term()) -> boolean().
valid_identifier(Value) -> is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 36.

-spec valid_name(term()) -> boolean().
valid_name(Value) -> is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 128.

-spec valid_correlation_id(term()) -> boolean().
valid_correlation_id(Value) ->
    is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 64 andalso
        re:run(Value, <<"^[A-Za-z0-9._:-]+$">>, [{capture, none}]) =:= match.
