-module(slg_gateway_sup).
-behaviour(supervisor).

%% @doc Gateway 监督树。监听器依赖认证闸门，因此采用 rest_for_one 保持启动与重启顺序。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    Children = [
        #{id => slg_gateway_session_metrics,
            start => {slg_gateway_session_metrics, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_session_metrics]},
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
    %% limiter 重启会连带重启 listener，清除旧请求对已失效 lease 状态的依赖。
    {ok, {#{strategy => rest_for_one, intensity => 5, period => 10}, Children}}.
