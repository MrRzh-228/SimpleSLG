-module(slg_world_command_io_sup).
-behaviour(supervisor).

%% @doc 世界命令阻塞 I/O 的 dynamic supervisor；每个 child 是 temporary，coordinator
%% 通过 monitor 回收槽位，MySQL 幂等/fencing 负责 worker 中断后的业务收敛。
-export([start_link/0, start_task/3, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_task(pid(), reference(), term()) -> {ok, pid()} | {error, term()}.
start_task(Coordinator, Ref, Operation) ->
    Child = #{id => Ref,
        start => {slg_world_command_io_worker, start_link, [Coordinator, Ref, Operation]},
        restart => temporary, shutdown => 5000, type => worker,
        modules => [slg_world_command_io_worker]},
    try supervisor:start_child(?MODULE, Child)
    catch exit:Reason -> {error, Reason}
    end.

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
