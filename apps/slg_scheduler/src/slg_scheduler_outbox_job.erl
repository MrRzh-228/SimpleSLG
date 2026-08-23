-module(slg_scheduler_outbox_job).

%% @doc 运行在 temporary supervised child 中的 outbox relay。
%%
%% actor-targeted 事件必须先由 store 原子投影为 delivery 并 fenced ACK outbox；NULL
%% recipient 继续使用已有 generic durable-handler 契约。整批共享一个 monotonic deadline，
%% 超时或 owner 丢失都不能把 transient mailbox send 写成发布成功。

-export([run/1]).

-ifdef(TEST).
-export([process_events_for_test/5, ws_event_type/1]).
-endif.

-define(RETRY_RESERVE_MS, 50).

-spec run(binary()) -> {ok, map()} | {error, term()}.
run(OwnerId) ->
    try
        WorkBudget = max(1, slg_scheduler_config:outbox_cycle_timeout_ms() -
            ?RETRY_RESERVE_MS),
        Deadline = erlang:monotonic_time(millisecond) + WorkBudget,
        BatchSize = slg_scheduler_config:batch_size(),
        case slg_store_api:claim_outbox(OwnerId,
                slg_scheduler_config:outbox_lease_seconds(), BatchSize) of
            {ok, Events} ->
                Summary0 = #{claimed => length(Events), projected => 0, delivered => 0,
                    deferred => 0, retried => 0, failed => 0, fenced => 0},
                Summary = process_events(Events, OwnerId, Summary0, Deadline,
                    production_adapter()),
                slg_scheduler_metrics:outbox(cycle_completed),
                {ok, Summary};
            {error, ClaimReason} ->
                slg_scheduler_metrics:outbox(cycle_failed),
                {error, ClaimReason}
        end
    catch
        Class:CatchReason:Stacktrace ->
            logger:error(#{event => scheduler_outbox_cycle_failed, class => Class,
                reason => CatchReason, stacktrace => Stacktrace}),
            slg_scheduler_metrics:outbox(cycle_failed),
            {error, scheduler_outbox_cycle_failed}
    end.

-spec process_events([map()], binary(), map(), integer(), map()) -> map().
process_events([], _OwnerId, Summary, _Deadline, _Adapter) -> Summary;
process_events([Event | Rest], OwnerId, Summary, Deadline, Adapter) ->
    case remaining_ms(Deadline) > ?RETRY_RESERVE_MS of
        false -> Summary#{deadline_exhausted => true};
        true ->
            Summary1 = process_event(Event, OwnerId, Summary, Adapter),
            process_events(Rest, OwnerId, Summary1, Deadline, Adapter)
    end.

-spec process_event(map(), binary(), map(), map()) -> map().
process_event(#{recipient_player_id := null} = Event, OwnerId, Summary, Adapter) ->
    Publish = maps:get(publish, Adapter),
    case Publish(Event#{outbox_owner_id => OwnerId}) of
        {ok, _Pid} ->
            slg_scheduler_metrics:outbox(delivered),
            increment(delivered, Summary);
        {error, _Reason} ->
            %% 保持既有 generic handler 语义：未 ACK 的 claim 只在 lease 到期后重放。
            slg_scheduler_metrics:outbox(no_subscriber),
            increment(deferred, Summary)
    end;
process_event(#{recipient_player_id := PlayerId, event_type := Type,
        event_id := EventId}, OwnerId, Summary, Adapter)
        when is_integer(PlayerId), PlayerId > 0 ->
    case ws_event_type(Type) of
        true ->
            Project = maps:get(project, Adapter),
            case Project(EventId, OwnerId) of
                {ok, _Projection} ->
                    slg_scheduler_metrics:outbox(projected),
                    increment(projected, Summary);
                {error, Error} ->
                    projection_error(EventId, OwnerId, Error, Summary, Adapter)
            end;
        false -> retry_event(EventId, OwnerId, {unsupported_ws_event_type, Type},
            Summary, Adapter)
    end;
process_event(#{event_id := EventId}, OwnerId, Summary, Adapter) ->
    retry_event(EventId, OwnerId, invalid_ws_recipient, Summary, Adapter).

-spec projection_error(binary(), binary(), term(), map(), map()) -> map().
projection_error(EventId, OwnerId, Error, Summary, Adapter) ->
    case error_code(Error) of
        outbox_claim_expired ->
            slg_scheduler_metrics:outbox(fenced), increment(fenced, Summary);
        outbox_not_claimed ->
            slg_scheduler_metrics:outbox(fenced), increment(fenced, Summary);
        Code -> retry_event(EventId, OwnerId, {ws_projection_failed, Code}, Summary, Adapter)
    end.

-spec retry_event(binary(), binary(), term(), map(), map()) -> map().
retry_event(EventId, OwnerId, Reason, Summary, Adapter) ->
    Retry = maps:get(retry, Adapter),
    case Retry(EventId, OwnerId, Reason) of
        {ok, pending} ->
            slg_scheduler_metrics:outbox(retried), increment(retried, Summary);
        {ok, failed} ->
            slg_scheduler_metrics:outbox(failed), increment(failed, Summary);
        {error, Error} ->
            case error_code(Error) of
                outbox_claim_expired ->
                    slg_scheduler_metrics:outbox(fenced), increment(fenced, Summary);
                outbox_not_claimed ->
                    slg_scheduler_metrics:outbox(fenced), increment(fenced, Summary);
                _ -> increment(deferred, Summary)
            end
    end.

-spec error_code(term()) -> term().
error_code(#{code := Code}) -> Code;
error_code(_Error) -> unknown.

-spec ws_event_type(term()) -> boolean().
ws_event_type(<<"march.started.v1">>) -> true;
ws_event_type(<<"march.arrived.v1">>) -> true;
ws_event_type(<<"march.completed.v1">>) -> true;
ws_event_type(<<"tile.changed.v1">>) -> true;
ws_event_type(<<"task.changed.v1">>) -> true;
ws_event_type(_Type) -> false.

-spec increment(atom(), map()) -> map().
increment(Key, Summary) -> Summary#{Key := maps:get(Key, Summary) + 1}.

-spec production_adapter() -> map().
production_adapter() -> #{project => fun slg_store_api:project_ws_delivery/2,
    publish => fun slg_scheduler_bus:publish_event/1,
    retry => fun slg_store_api:retry_outbox/3}.

-spec remaining_ms(integer()) -> non_neg_integer().
remaining_ms(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

-ifdef(TEST).
process_events_for_test(Events, OwnerId, Summary, BudgetMs, Adapter) ->
    process_events(Events, OwnerId, Summary,
        erlang:monotonic_time(millisecond) + BudgetMs, Adapter).
-endif.
