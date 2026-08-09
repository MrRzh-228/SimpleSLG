-module(slg_core_cluster_probe).

%% @doc 单次、可终止的种子节点探测任务。
%% 将可能阻塞的 net_adm:ping/1 与集群 gen_server 隔离，完成后立即正常退出。

-export([start_link/2, init/2]).

-spec start_link(pid(), node()) -> {ok, pid()} | {error, term()}.
start_link(Owner, Seed) ->
    proc_lib:start_link(?MODULE, init, [Owner, Seed]).

-spec init(pid(), node()) -> no_return().
init(Owner, Seed) ->
    proc_lib:init_ack({ok, self()}),
    Result = net_adm:ping(Seed),
    Owner ! {cluster_probe_result, self(), Seed, Result},
    exit(normal).
