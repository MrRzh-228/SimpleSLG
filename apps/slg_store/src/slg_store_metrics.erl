-module(slg_store_metrics).

%% @doc 记录存储请求数量、错误和节点内耗时；只使用 monotonic time 计算延迟。

-export([declare/0, observe/3]).

-spec declare() -> ok.
declare() ->
    _ = prometheus_counter:declare([
        {name, slg_store_requests_total},
        {help, "Storage operations by backend and result."},
        {labels, [backend, result]}
    ]),
    _ = prometheus_histogram:declare([
        {name, slg_store_request_duration_seconds},
        {help, "Storage operation duration in seconds."},
        {labels, [backend]},
        {buckets, [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5]}
    ]),
    ok.

-spec observe(mysql | redis, ok | error, integer()) -> ok.
observe(Backend, Result, Started) ->
    Duration = erlang:convert_time_unit(
        erlang:monotonic_time() - Started, native, microsecond
    ) / 1000000,
    try
        _ = prometheus_counter:inc(slg_store_requests_total, [Backend, Result]),
        _ = prometheus_histogram:observe(slg_store_request_duration_seconds, [Backend], Duration)
    catch
        _:_ -> ok
    end,
    ok.
