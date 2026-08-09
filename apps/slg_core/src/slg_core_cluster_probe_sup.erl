-module(slg_core_cluster_probe_sup).
-behaviour(supervisor).

%% @doc 动态监督短生命周期的集群探测 worker。
%% child 使用 temporary，失败由下一轮重连重新调度，而不是由 supervisor 原地无限重启。

-export([start_link/0, start_probe/2, terminate_probe/1]).
-export([init/1]).

-type child_id() :: {slg_core_cluster_probe, reference()}.

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_probe(pid(), node()) -> {ok, child_id(), pid()} | {error, term()}.
start_probe(Owner, Seed) ->
    ChildId = {slg_core_cluster_probe, make_ref()},
    ChildSpec = #{
        id => ChildId,
        start => {slg_core_cluster_probe, start_link, [Owner, Seed]},
        restart => temporary,
        %% 探测没有需要刷盘的状态，超时终止必须立即释放并发名额。
        shutdown => brutal_kill,
        type => worker,
        modules => [slg_core_cluster_probe]
    },
    case supervisor:start_child(?MODULE, ChildSpec) of
        {ok, Pid} ->
            {ok, ChildId, Pid};
        {error, Reason} ->
            {error, Reason}
    end.

-spec terminate_probe(child_id()) -> ok.
terminate_probe(ChildId) ->
    case supervisor:terminate_child(?MODULE, ChildId) of
        ok ->
            _ = supervisor:delete_child(?MODULE, ChildId),
            ok;
        {error, not_found} ->
            ok
    end.

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    {ok, {#{strategy => one_for_one, intensity => 20, period => 10}, []}}.
