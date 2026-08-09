-module(slg_protocol_sup).
-behaviour(supervisor).

%% @doc 协议 application 的监督边界；当前编解码均为纯函数，因此没有长期 child。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, []}}.
