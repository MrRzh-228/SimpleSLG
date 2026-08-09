-module(slg_core_api).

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
