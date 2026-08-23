-module(slg_scheduler_config).

%% @doc 调度器配置集中约束；所有循环和批量操作都有上限，避免 Redis/MySQL
%% 恢复时把无界 backlog 一次性压入 scheduler mailbox。

-export([poll_interval_ms/0, batch_size/0, task_lease_seconds/0,
    task_dispatch_timeout_ms/0, task_cycle_timeout_ms/0,
    outbox_lease_seconds/0, outbox_cycle_timeout_ms/0,
    delivery_lease_seconds/0, delivery_dispatch_timeout_ms/0,
    delivery_cycle_timeout_ms/0, max_backoff_seconds/0]).

-define(MAX_BATCH_SIZE, 1000).

-spec poll_interval_ms() -> pos_integer().
poll_interval_ms() -> bounded_env("SLG_SCHEDULER_POLL_INTERVAL_MS", poll_interval_ms, 1000, 100, 60000).

-spec batch_size() -> pos_integer().
batch_size() -> bounded_env("SLG_SCHEDULER_BATCH_SIZE", batch_size, 32, 1, ?MAX_BATCH_SIZE).

-spec task_lease_seconds() -> pos_integer().
task_lease_seconds() -> bounded_env("SLG_SCHEDULER_TASK_LEASE_SECONDS", task_lease_seconds, 30, 1, 3600).

%% admission 与整个 cycle 的硬预算都严格短于 claim lease，给原 owner 的 fenced retry 留出余量。
-spec task_dispatch_timeout_ms() -> pos_integer().
task_dispatch_timeout_ms() ->
    Configured = bounded_env("SLG_SCHEDULER_TASK_DISPATCH_TIMEOUT_MS",
        task_dispatch_timeout_ms, 1000, 10, 10000),
    min(Configured, max(10, task_lease_seconds() * 1000 div 4)).

-spec task_cycle_timeout_ms() -> pos_integer().
task_cycle_timeout_ms() ->
    Configured = bounded_env("SLG_SCHEDULER_TASK_CYCLE_TIMEOUT_MS",
        task_cycle_timeout_ms, 5000, 20, 60000),
    min(Configured, max(20, task_lease_seconds() * 1000 div 2)).

-spec outbox_lease_seconds() -> pos_integer().
outbox_lease_seconds() -> bounded_env("SLG_SCHEDULER_OUTBOX_LEASE_SECONDS", outbox_lease_seconds, 30, 1, 3600).

-spec outbox_cycle_timeout_ms() -> pos_integer().
outbox_cycle_timeout_ms() ->
    Configured = bounded_env("SLG_SCHEDULER_OUTBOX_CYCLE_TIMEOUT_MS",
        outbox_cycle_timeout_ms, 5000, 20, 60000),
    min(Configured, max(20, outbox_lease_seconds() * 1000 div 2)).

-spec delivery_lease_seconds() -> pos_integer().
delivery_lease_seconds() -> bounded_env("SLG_SCHEDULER_DELIVERY_LEASE_SECONDS",
    delivery_lease_seconds, 30, 1, 3600).

-spec delivery_dispatch_timeout_ms() -> pos_integer().
delivery_dispatch_timeout_ms() ->
    Configured = bounded_env("SLG_SCHEDULER_DELIVERY_DISPATCH_TIMEOUT_MS",
        delivery_dispatch_timeout_ms, 1000, 10, 10000),
    min(Configured, max(10, delivery_lease_seconds() * 1000 div 4)).

-spec delivery_cycle_timeout_ms() -> pos_integer().
delivery_cycle_timeout_ms() ->
    Configured = bounded_env("SLG_SCHEDULER_DELIVERY_CYCLE_TIMEOUT_MS",
        delivery_cycle_timeout_ms, 5000, 20, 60000),
    min(Configured, max(20, delivery_lease_seconds() * 1000 div 2)).

-spec max_backoff_seconds() -> pos_integer().
max_backoff_seconds() -> bounded_env("SLG_SCHEDULER_MAX_BACKOFF_SECONDS", max_backoff_seconds, 300, 1, 86400).

-spec bounded_env(string(), atom(), integer(), integer(), integer()) -> pos_integer().
bounded_env(Name, AppKey, Default, Minimum, Maximum) ->
    AppDefault = application:get_env(slg_scheduler, AppKey, Default),
    Value = case os:getenv(Name) of
        false -> AppDefault;
        String ->
            try list_to_integer(String)
            catch error:badarg -> error({invalid_environment, Name, String})
            end
    end,
    case is_integer(Value) andalso Value >= Minimum andalso Value =< Maximum of
        true -> Value;
        false -> error({invalid_environment, Name, Value})
    end.
