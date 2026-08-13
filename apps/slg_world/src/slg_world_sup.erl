-module(slg_world_sup).
-behaviour(supervisor).

%% @doc 世界领域顶层监督树。lease I/O 与 coordinator 位于 Partition supervisor 之前；
%% rest_for_one 保证 coordinator 重启时连同 Partition 一起重建并重新 watch，不能留下
%% “进程仍可读但永远不再领取 lease”的孤儿投影。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    SupFlags = #{strategy => rest_for_one, intensity => 5, period => 10},
    Children = [
        #{
            id => slg_world_lease_io_sup,
            start => {slg_world_lease_io_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_world_lease_io_sup]
        },
        #{
            id => slg_world_lease_manager,
            start => {slg_world_lease_manager, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_world_lease_manager]
        },
        #{
            id => slg_world_command_io_sup,
            start => {slg_world_command_io_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_world_command_io_sup]
        },
        #{
            id => slg_world_command_manager,
            start => {slg_world_command_manager, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_world_command_manager]
        },
        #{
            id => slg_world_build_task_handler,
            start => {slg_world_build_task_handler, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_world_build_task_handler]
        },
        #{
            id => slg_world_march_task_handler,
            start => {slg_world_march_task_handler, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_world_march_task_handler]
        },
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
