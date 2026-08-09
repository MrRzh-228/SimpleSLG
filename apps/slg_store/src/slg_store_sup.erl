-module(slg_store_sup).
-behaviour(supervisor).

%% @doc 存储基础设施监督树；enabled=false 时保留 application facade，但不启动外部连接。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    Children = case slg_store_config:enabled() of
        true -> [mysql_pool_spec(), redis_pool_spec(), admission_pool_spec()];
        false -> []
    end,
    %% 准入池依赖前面的连接监督树；连接树重启时同步重建准入状态，清除所有旧 lease。
    {ok, {#{strategy => rest_for_one, intensity => 5, period => 10}, Children}}.

-spec mysql_pool_spec() -> supervisor:child_spec().
mysql_pool_spec() -> #{
    id => slg_store_mysql_pool_sup,
    start => {slg_store_mysql_pool_sup, start_link, []},
    restart => permanent,
    shutdown => infinity,
    type => supervisor,
    modules => [slg_store_mysql_pool_sup]
}.

-spec redis_pool_spec() -> supervisor:child_spec().
redis_pool_spec() -> #{
    id => slg_store_redis_pool_sup,
    start => {slg_store_redis_pool_sup, start_link, []},
    restart => permanent,
    shutdown => infinity,
    type => supervisor,
    modules => [slg_store_redis_pool_sup]
}.

-spec admission_pool_spec() -> supervisor:child_spec().
admission_pool_spec() -> #{
    id => slg_store_pool,
    start => {slg_store_pool, start_link, []},
    restart => permanent,
    shutdown => 5000,
    type => worker,
    modules => [slg_store_pool]
}.
