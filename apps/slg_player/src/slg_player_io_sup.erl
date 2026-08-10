-module(slg_player_io_sup).
-behaviour(supervisor).

%% @doc 玩家阻塞 I/O 的动态监督入口。
%% 每个 task 只执行一次有 query timeout 的操作并采用 temporary 重启策略，owner 通过 monitor
%% 接收结果或崩溃；完成后 child spec 自动移除，不会积累临时 worker。

-export([start_link/0, start_task/3, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_task(pid(), reference(), term()) -> {ok, pid()} | {error, term()}.
start_task(OwnerPid, Ref, Operation) ->
    Child = #{id => Ref,
        start => {slg_player_io_worker, start_link, [OwnerPid, Ref, Operation]},
        restart => temporary,
        shutdown => 5000,
        type => worker,
        modules => [slg_player_io_worker]},
    try supervisor:start_child(?MODULE, Child)
    catch
        exit:Reason -> {error, Reason}
    end.

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
