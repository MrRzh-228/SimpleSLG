-module(slg_scheduler_outbox_job).

%% @doc 运行在临时受监督进程中的 outbox relay。
%% 成功发送给 pg handler 只表示“可见”，并不表示已持久处理；handler 必须用
%% outbox_owner_id 显式 ack。未 ack 的行保持 running，lease 过期后按 event_id 重放。

-export([run/1]).

-spec run(binary()) -> {ok, map()} | {error, term()}.
run(OwnerId) ->
    try
        BatchSize = slg_scheduler_config:batch_size(),
        case slg_store_api:claim_outbox(OwnerId,
                slg_scheduler_config:outbox_lease_seconds(), BatchSize) of
            {ok, Events} ->
                Summary = publish_events(Events, OwnerId,
                    #{claimed => length(Events), delivered => 0, deferred => 0}),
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

-spec publish_events([map()], binary(), map()) -> map().
publish_events([], _OwnerId, Summary) -> Summary;
publish_events([Event | Rest], OwnerId, Summary) ->
    DispatchEvent = Event#{outbox_owner_id => OwnerId},
    Summary1 = case slg_scheduler_bus:publish_event(DispatchEvent) of
        {ok, _Pid} ->
            %% 不能在这里 mark_published：pg mailbox 没有持久 ACK 语义。
            slg_scheduler_metrics:outbox(delivered),
            Summary#{delivered := maps:get(delivered, Summary) + 1};
        {error, no_subscribers} ->
            %% 保留 claim 到 lease 到期而非消耗 retry 次数并标记失败，确保事件一直保留到
            %% 有可用的 durable handler；这段时间不会有任何“已发布”假象。
            slg_scheduler_metrics:outbox(no_subscriber),
            Summary#{deferred := maps:get(deferred, Summary) + 1}
    end,
    publish_events(Rest, OwnerId, Summary1).
