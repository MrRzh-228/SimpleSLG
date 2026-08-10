-module(slg_core_system_clock).
-behaviour(slg_core_clock).

%% @doc 生产 UTC wall clock；仅用于可持久化业务时间，节点内耗时仍使用 monotonic time。
-export([utc_seconds/0]).

-spec utc_seconds() -> non_neg_integer().
utc_seconds() -> erlang:system_time(second).
