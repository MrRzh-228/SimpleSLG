-module(slg_scheduler_config).

%% @doc 调度器配置集中约束；所有循环和批量操作都有上限，避免 Redis/MySQL
%% 恢复时把无界 backlog 一次性压入 scheduler mailbox。

-export([poll_interval_ms/0, batch_size/0, task_lease_seconds/0,
    outbox_lease_seconds/0, max_backoff_seconds/0]).

-define(MAX_BATCH_SIZE, 1000).

-spec poll_interval_ms() -> pos_integer().
poll_interval_ms() -> bounded_env("SLG_SCHEDULER_POLL_INTERVAL_MS", poll_interval_ms, 1000, 100, 60000).

-spec batch_size() -> pos_integer().
batch_size() -> bounded_env("SLG_SCHEDULER_BATCH_SIZE", batch_size, 32, 1, ?MAX_BATCH_SIZE).

-spec task_lease_seconds() -> pos_integer().
task_lease_seconds() -> bounded_env("SLG_SCHEDULER_TASK_LEASE_SECONDS", task_lease_seconds, 30, 1, 3600).

-spec outbox_lease_seconds() -> pos_integer().
outbox_lease_seconds() -> bounded_env("SLG_SCHEDULER_OUTBOX_LEASE_SECONDS", outbox_lease_seconds, 30, 1, 3600).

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
