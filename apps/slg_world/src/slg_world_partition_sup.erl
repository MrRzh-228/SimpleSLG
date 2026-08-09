-module(slg_world_partition_sup).
-behaviour(supervisor).

%% @doc 地图逻辑 Partition worker 的动态监督入口。
%% 当前尚未实现 owner/lease；未来 child 启动前必须校验持久化 epoch，不能把 supervisor 当作归属权威。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
