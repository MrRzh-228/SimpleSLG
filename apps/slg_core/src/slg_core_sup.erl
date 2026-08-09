-module(slg_core_sup).
-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    SupFlags = #{strategy => one_for_all, intensity => 5, period => 10},
    Children = [
        #{
            id => slg_core_config_server,
            start => {slg_core_config_server, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_core_config_server]
        },
        #{
            id => slg_core_cluster_probe_sup,
            start => {slg_core_cluster_probe_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_core_cluster_probe_sup]
        },
        #{
            id => slg_core_cluster,
            start => {slg_core_cluster, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_core_cluster]
        }
    ],
    {ok, {SupFlags, Children}}.
