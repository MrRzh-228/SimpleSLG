-module(slg_scheduler_sup).
-behaviour(supervisor).

%% @doc 持久 deadline task worker 的监督入口。
%% worker 只负责发现、claim 和投递稳定 ID；阻塞 I/O 放在动态受监督 child，领域
%% handler 自己在事务内完成/确认，因此重启不会把权威状态留在 timer 或进程内存中。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    Children = [
        #{id => slg_scheduler_io_sup,
            start => {slg_scheduler_io_sup, start_link, []},
            restart => permanent, shutdown => 5000, type => supervisor,
            modules => [slg_scheduler_io_sup]},
        #{id => slg_scheduler_task_worker,
            start => {slg_scheduler_task_worker, start_link, []},
            restart => permanent, shutdown => 5000, type => worker,
            modules => [slg_scheduler_task_worker]},
        #{id => slg_scheduler_outbox_worker,
            start => {slg_scheduler_outbox_worker, start_link, []},
            restart => permanent, shutdown => 5000, type => worker,
            modules => [slg_scheduler_outbox_worker]},
        #{id => slg_scheduler_ws_delivery_worker,
            start => {slg_scheduler_ws_delivery_worker, start_link, []},
            restart => permanent, shutdown => 5000, type => worker,
            modules => [slg_scheduler_ws_delivery_worker]}
    ],
    %% I/O supervisor 重启时同时重启其后的 owner，避免遗留的 in-flight 结果回到旧状态机。
    {ok, {#{strategy => rest_for_one, intensity => 5, period => 10}, Children}}.
