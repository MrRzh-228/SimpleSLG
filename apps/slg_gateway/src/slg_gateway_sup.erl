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
        #{id => slg_gateway_scheduler_client,
            start => {slg_gateway_scheduler_client, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_scheduler_client]},
        #{id => slg_gateway_auth_limiter,
            start => {slg_gateway_auth_limiter, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_auth_limiter]},
        #{id => slg_gateway_delivery_admission,
            start => {slg_gateway_delivery_admission, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_delivery_admission]},
        #{id => slg_gateway_world_dispatcher,
            start => {slg_gateway_world_dispatcher, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_world_dispatcher]},
        #{id => slg_gateway_world_request_sup,
            start => {slg_gateway_world_request_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [slg_gateway_world_request_sup]},
        #{id => slg_gateway_http,
            start => {slg_gateway_http, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_gateway_http]}
    ],
    %% delivery admission 位于 listener 前；owner 重启会关闭旧连接，避免 registry/credit
    %% 清空后旧 socket 继续存活。dispatcher 位于 request supervisor 前；它重启时 rest_for_one 会终止
    %% 全部旧 worker，避免计数归零后旧 I/O 仍存活而突破上限。limiter 重启同样清理整条路径。
    {ok, {#{strategy => rest_for_one, intensity => 5, period => 10}, Children}}.
