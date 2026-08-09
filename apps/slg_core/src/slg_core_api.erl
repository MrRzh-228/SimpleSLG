-module(slg_core_api).

%% @doc 所有 application 健康 facade 的公共节点摘要；connected_nodes 只是临时通信视图。

-export([health/0]).

-type health() :: #{
    status := up,
    node := node(),
    connected_nodes := [node()],
    otp_release := string()
}.

-export_type([health/0]).

-spec health() -> health().
health() ->
    #{
        status => up,
        node => node(),
        connected_nodes => nodes(),
        otp_release => erlang:system_info(otp_release)
    }.
