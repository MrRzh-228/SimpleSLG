-module(slg_world_sup).
-behaviour(supervisor).

%% @doc 世界领域顶层监督树。当前只建立 Partition 动态监督边界。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    SupFlags = #{strategy => one_for_one, intensity => 5, period => 10},
    Children = [
        #{
            id => slg_world_partition_sup,
            start => {slg_world_partition_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_world_partition_sup]
        }
    ],
    {ok, {SupFlags, Children}}.
