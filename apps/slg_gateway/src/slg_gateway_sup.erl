-module(slg_gateway_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    Children = [
        #{id => slg_gateway_auth_limiter,
            start => {slg_gateway_auth_limiter, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_auth_limiter]},
        #{id => slg_gateway_http,
            start => {slg_gateway_http, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_http]}
    ],
    {ok, {#{strategy => rest_for_one, intensity => 5, period => 10}, Children}}.
