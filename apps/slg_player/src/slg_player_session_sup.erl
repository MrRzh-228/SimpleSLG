-module(slg_player_session_sup).
-behaviour(supervisor).

%% @doc 在线玩家进程的动态监督入口。
%% 当前尚未注册 child；后续每位玩家 worker 必须由这里监督，并由单进程串行化玩家命令。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
