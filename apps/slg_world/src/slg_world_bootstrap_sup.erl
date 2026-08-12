-module(slg_world_bootstrap_sup).
-behaviour(supervisor).

%% @doc 地图初始化 worker 的动态监督边界。worker 为 temporary，完成或失败后不会形成重启风暴；
%% coordinator 根据有界退避显式发起下一次尝试。

-export([start_link/0, start_worker/4, terminate_worker/1, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_worker(pid(), reference(), persistent | generated, map()) ->
    {ok, pid()} | {error, term()}.
start_worker(Coordinator, AttemptRef, Mode, World) ->
    %% worker module 注入点只用于确定性的故障恢复测试；生产未配置时始终使用
    %% 真实受监督 worker，动态 child 仍由本 supervisor 统一回收。
    WorkerModule = application:get_env(slg_world, bootstrap_worker_module,
        slg_world_bootstrap_worker),
    ChildSpec = #{id => {?MODULE, AttemptRef},
        start => {WorkerModule, start_link,
            [Coordinator, AttemptRef, Mode, World]},
        restart => temporary, shutdown => 5000, type => worker,
        modules => [WorkerModule]},
    supervisor:start_child(?MODULE, ChildSpec).

-spec terminate_worker(reference()) -> ok.
terminate_worker(AttemptRef) ->
    ChildId = {?MODULE, AttemptRef},
    case supervisor:terminate_child(?MODULE, ChildId) of
        ok -> ok;
        {error, not_found} -> ok
    end.

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, []}}.
