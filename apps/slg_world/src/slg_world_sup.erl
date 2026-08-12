-module(slg_world_sup).
-behaviour(supervisor).

%% @doc 世界领域顶层监督树。初始化 coordinator 位于两个动态 supervisor 之后，
%% rest_for_one 保证底层生命周期边界重启时重新装载可重建 Partition 投影。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    SupFlags = #{strategy => rest_for_one, intensity => 5, period => 10},
    Children = [
        #{
            id => slg_world_partition_sup,
            start => {slg_world_partition_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_world_partition_sup]
        },
        #{
            id => slg_world_bootstrap_sup,
            start => {slg_world_bootstrap_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_world_bootstrap_sup]
        },
        #{
            id => slg_world_bootstrap,
            start => {slg_world_bootstrap, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_world_bootstrap]
        }
    ],
    {ok, {SupFlags, Children}}.
