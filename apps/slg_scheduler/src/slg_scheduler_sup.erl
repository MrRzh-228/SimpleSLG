-module(slg_scheduler_sup).
-behaviour(supervisor).

%% @doc 持久 deadline task worker 的监督入口。
%% 当前阶段没有调度 child；未来调度器只能投递幂等领域命令，不能直接修改玩家或 Partition 状态。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, []}}.
