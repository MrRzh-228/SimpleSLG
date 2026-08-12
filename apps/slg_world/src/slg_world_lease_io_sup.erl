-module(slg_world_lease_io_sup).
-behaviour(supervisor).

%% @doc Partition lease I/O 的 temporary worker 监督边界。coordinator 同时限制 in-flight
%% 和 pending 数量；supervisor 负责 worker 异常回收，不让阻塞 I/O 落入 Partition callback。

-export([start_link/0, start_task/3, terminate_task/1, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_task(pid(), reference(), term()) -> {ok, pid()} | {error, term()}.
start_task(Coordinator, Ref, Operation) ->
    Child = #{id => Ref,
        start => {slg_world_lease_io_worker, start_link, [Coordinator, Ref, Operation]},
        restart => temporary, shutdown => 5000, type => worker,
        modules => [slg_world_lease_io_worker]},
    try supervisor:start_child(?MODULE, Child)
    catch exit:Reason -> {error, Reason}
    end.

-spec terminate_task(reference()) -> ok.
terminate_task(Ref) ->
    case supervisor:terminate_child(?MODULE, Ref) of
        ok -> ok;
        {error, not_found} -> ok
    end.

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
