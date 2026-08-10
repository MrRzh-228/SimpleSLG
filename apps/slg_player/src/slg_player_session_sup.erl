-module(slg_player_session_sup).
-behaviour(supervisor).

%% @doc 在线玩家进程的动态监督入口。
%% transient child 异常退出时自动从 MySQL 恢复；正常停止后可由 facade 重新启动。

-export([start_link/0, start_player/1, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_player(pos_integer()) -> {ok, pid()} | {error, term()}.
start_player(PlayerId) ->
    Child = #{id => {slg_player_session, PlayerId},
        start => {slg_player_session, start_link, [PlayerId]},
        restart => transient,
        shutdown => 5000,
        type => worker,
        modules => [slg_player_session]},
    case supervisor:start_child(?MODULE, Child) of
        {error, already_present} -> supervisor:restart_child(?MODULE,
            {slg_player_session, PlayerId});
        Result -> Result
    end.

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
