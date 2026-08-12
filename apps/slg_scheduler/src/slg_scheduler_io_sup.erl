-module(slg_scheduler_io_sup).
-behaviour(supervisor).

%% @doc 调度器阻塞 I/O 的动态监督入口。
%% 每个 cycle 都是 temporary child：完成后自动移除；owner 退出由 monitor 终止 child，
%% 因而 MySQL/Redis 短暂阻塞不会卡住 worker callback，也不会泄漏后台进程。

-export([start_link/0, start_task/3, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_task(pid(), reference(), term()) -> {ok, pid()} | {error, term()}.
start_task(OwnerPid, Ref, Operation) ->
    Child = #{id => Ref,
        start => {slg_scheduler_io_worker, start_link, [OwnerPid, Ref, Operation]},
        restart => temporary,
        shutdown => 5000,
        type => worker,
        modules => [slg_scheduler_io_worker]},
    try supervisor:start_child(?MODULE, Child)
    catch
        exit:Reason -> {error, Reason}
    end.

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
