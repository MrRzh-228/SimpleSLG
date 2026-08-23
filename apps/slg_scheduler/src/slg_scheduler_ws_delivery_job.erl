-module(slg_scheduler_ws_delivery_job).

%% @doc MySQL delivery 的一次有界 claim/admission cycle。
%% accepted 后不 ACK：client ACK 之前 claim 保留，worker 或节点中断后由 lease 到期接管。
%% 暂时无连接、busy、timeout 等只 fenced release 并退避，不升级为永久失败。

-export([run/1]).

-ifdef(TEST).
-export([process_deliveries_for_test/5]).
-endif.

-define(RELEASE_RESERVE_MS, 50).

-spec run(binary()) -> {ok, map()} | {error, term()}.
run(OwnerId) ->
    try
        WorkBudget = max(1, slg_scheduler_config:delivery_cycle_timeout_ms() -
            ?RELEASE_RESERVE_MS),
        Deadline = erlang:monotonic_time(millisecond) + WorkBudget,
        case slg_store_api:claim_ws_deliveries(OwnerId,
                slg_scheduler_config:delivery_lease_seconds(),
                slg_scheduler_config:batch_size()) of
            {ok, Deliveries} ->
                Summary0 = #{claimed => length(Deliveries), accepted => 0, released => 0,
                    acknowledged => 0, failed => 0, fenced => 0, deferred => 0},
                Summary = process_deliveries(Deliveries, OwnerId, Summary0, Deadline,
                    production_adapter()),
                slg_scheduler_metrics:delivery(cycle_completed),
                {ok, Summary};
            {error, ClaimReason} ->
                slg_scheduler_metrics:delivery(cycle_failed),
                {error, ClaimReason}
        end
    catch
        Class:CatchReason:Stacktrace ->
            logger:error(#{event => scheduler_ws_delivery_cycle_failed, class => Class,
                reason => CatchReason, stacktrace => Stacktrace}),
            slg_scheduler_metrics:delivery(cycle_failed),
            {error, scheduler_ws_delivery_cycle_failed}
    end.

-spec process_deliveries([map()], binary(), map(), integer(), map()) -> map().
process_deliveries([], _OwnerId, Summary, _Deadline, _Adapter) -> Summary;
process_deliveries([Delivery | Rest], OwnerId, Summary, Deadline, Adapter) ->
    Remaining = remaining_ms(Deadline),
    case Remaining > ?RELEASE_RESERVE_MS of
        false -> Summary#{deadline_exhausted => true};
        true ->
            Dispatch = maps:get(dispatch, Adapter),
            Budget = min(slg_scheduler_config:delivery_dispatch_timeout_ms(),
                Remaining - ?RELEASE_RESERVE_MS),
            Summary1 = case Dispatch(Delivery, Budget) of
                {ok, _Pid} ->
                    %% admission ACK 不能写 websocket_deliveries.acked_at。
                    slg_scheduler_metrics:delivery(accepted), increment(accepted, Summary);
                {error, {permanent, Reason}} ->
                    fail(Delivery, OwnerId, Reason, Summary, Adapter);
                {error, Reason} -> release(Delivery, OwnerId, Reason, Summary, Adapter)
            end,
            process_deliveries(Rest, OwnerId, Summary1, Deadline, Adapter)
    end.

-spec fail(map(), binary(), term(), map(), map()) -> map().
fail(#{delivery_id := DeliveryId}, OwnerId, Reason, Summary, Adapter) ->
    Fail = maps:get(fail, Adapter),
    case Fail(DeliveryId, OwnerId, {permanent_delivery_encoding, Reason}) of
        {ok, failed} ->
            slg_scheduler_metrics:delivery(failed), increment(failed, Summary);
        {ok, acked} -> increment(acknowledged, Summary);
        {error, Error} ->
            case error_code(Error) of
                ws_delivery_claim_expired ->
                    slg_scheduler_metrics:delivery(fenced), increment(fenced, Summary);
                ws_delivery_not_claimed ->
                    slg_scheduler_metrics:delivery(fenced), increment(fenced, Summary);
                _ -> increment(deferred, Summary)
            end
    end.

-spec release(map(), binary(), term(), map(), map()) -> map().
release(#{delivery_id := DeliveryId}, OwnerId, Reason, Summary, Adapter) ->
    Release = maps:get(release, Adapter),
    case Release(DeliveryId, OwnerId, {delivery_not_accepted, Reason}) of
        {ok, pending} ->
            slg_scheduler_metrics:delivery(released), increment(released, Summary);
        {ok, acked} -> increment(acknowledged, Summary);
        {ok, failed} -> increment(deferred, Summary);
        {error, Error} ->
            case error_code(Error) of
                ws_delivery_claim_expired ->
                    slg_scheduler_metrics:delivery(fenced), increment(fenced, Summary);
                ws_delivery_not_claimed ->
                    slg_scheduler_metrics:delivery(fenced), increment(fenced, Summary);
                _ -> increment(deferred, Summary)
            end
    end.

-spec error_code(term()) -> term().
error_code(#{code := Code}) -> Code;
error_code(_Error) -> unknown.

-spec increment(atom(), map()) -> map().
increment(Key, Summary) -> Summary#{Key := maps:get(Key, Summary) + 1}.

-spec production_adapter() -> map().
production_adapter() -> #{dispatch => fun slg_scheduler_bus:deliver_ws/2,
    release => fun slg_store_api:release_ws_delivery/3,
    fail => fun slg_store_api:fail_ws_delivery/3}.

-spec remaining_ms(integer()) -> non_neg_integer().
remaining_ms(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

-ifdef(TEST).
process_deliveries_for_test(Deliveries, OwnerId, Summary, BudgetMs, Adapter) ->
    process_deliveries(Deliveries, OwnerId, Summary,
        erlang:monotonic_time(millisecond) + BudgetMs, Adapter).
-endif.
