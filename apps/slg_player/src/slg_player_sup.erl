-module(slg_player_sup).
-behaviour(supervisor).

%% @doc 玩家领域顶层监督树。指标 registry 监视动态玩家进程，但不持有玩家权威状态。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    SupFlags = #{strategy => rest_for_one, intensity => 5, period => 10},
    Children = [
        #{
            id => slg_player_metrics,
            start => {slg_player_metrics, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_player_metrics]
        },
        #{
            id => slg_player_io_sup,
            start => {slg_player_io_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_player_io_sup]
        },
        #{
            id => slg_player_building_task_handler,
            start => {slg_player_building_task_handler, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_player_building_task_handler]
        },
        #{
            id => slg_player_session_sup,
            start => {slg_player_session_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_player_session_sup]
        }
    ],
    {ok, {SupFlags, Children}}.
