-module(slg_core_sup).
-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    %% pg scope、配置、探测 supervisor 与集群管理器构成同一运行单元；
    %% 任一永久子进程异常时整体重建，避免服务视图继续使用不一致的配置或探测状态。
    SupFlags = #{strategy => one_for_all, intensity => 5, period => 10},
    Children = [
        #{
            id => slg_core_pg,
            start => {pg, start_link, [slg_core_pg]},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [pg]
        },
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
