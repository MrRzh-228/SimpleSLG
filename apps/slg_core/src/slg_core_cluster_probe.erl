-module(slg_core_cluster_probe).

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
