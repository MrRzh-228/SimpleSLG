-module(slg_store_mysql_pool_sup).
-behaviour(supervisor).

%% @doc 监督固定数量的 MySQL 连接槽位。
%% 对外只返回已完成所有权交接的连接，重连中的 slot 不计入健康容量。

-export([start_link/0, connection_pids/0]).
-export([init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec connection_pids() -> [pid()].
connection_pids() ->
    Slots = [Pid || {_Id, Pid, worker, _} <- supervisor:which_children(?MODULE), is_pid(Pid)],
    lists:filtermap(fun slg_store_mysql_slot:connection/1, Slots).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    Children = [child_spec(Index) || Index <- lists:seq(1, slg_store_config:mysql_pool_size())],
    {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, Children}}.

-spec child_spec(pos_integer()) -> supervisor:child_spec().
child_spec(Index) -> #{
    id => {slg_store_mysql_slot, Index},
    start => {slg_store_mysql_slot, start_link, [Index]},
    restart => permanent,
    shutdown => 5000,
    type => worker,
    modules => [slg_store_mysql_slot]
}.
