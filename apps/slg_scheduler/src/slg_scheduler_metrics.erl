-module(slg_scheduler_metrics).

%% @doc 调度器只记录聚合计数；任务 payload 和错误正文不进入指标标签，避免
%% 高基数与敏感数据泄露。Prometheus 不可用时指标不能影响权威状态流转。

-export([declare/0, task/1, outbox/1, delivery/1]).

-spec declare() -> ok.
declare() ->
    _ = prometheus_counter:declare([{name, slg_scheduler_tasks_total},
        {help, "Durable task scheduler operations."}, {labels, [result]}]),
    _ = prometheus_counter:declare([{name, slg_scheduler_outbox_total},
        {help, "Outbox publisher operations."}, {labels, [result]}]),
    _ = prometheus_counter:declare([{name, slg_scheduler_delivery_total},
        {help, "Durable WebSocket delivery operations."}, {labels, [result]}]),
    ok.

-spec task(atom()) -> ok.
task(Result) -> increment(slg_scheduler_tasks_total, Result).

-spec outbox(atom()) -> ok.
outbox(Result) -> increment(slg_scheduler_outbox_total, Result).

-spec delivery(atom()) -> ok.
delivery(Result) -> increment(slg_scheduler_delivery_total, Result).

-spec increment(atom(), atom()) -> ok.
increment(Name, Result) ->
    try
        _ = prometheus_counter:inc(Name, [Result]),
        ok
    catch
        _:_ -> ok
    end.
