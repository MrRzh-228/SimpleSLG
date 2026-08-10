-module(slg_gateway_http).
-behaviour(gen_server).

%% @doc Cowboy/Ranch listener 的监督包装。
%% listener 生命周期跟随本 worker，启动失败使 supervisor 明确失败，terminate 时停止监听。

-export([start_link/0, port/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(LISTENER, slg_gateway_http_listener).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec port() -> {ok, inet:port_number()} | {error, unavailable}.
port() ->
    try gen_server:call(?MODULE, port, 1000)
    catch exit:_ -> {error, unavailable}
    end.

init([]) ->
    Dispatch = cowboy_router:compile([{'_', [
        {<<"/health">>, slg_gateway_health_handler, live},
        {<<"/health/live">>, slg_gateway_health_handler, live},
        {<<"/health/ready">>, slg_gateway_health_handler, ready},
        {<<"/metrics">>, slg_gateway_metrics_handler, #{}},
        {<<"/v1/accounts/register">>, slg_gateway_account_handler, register},
        {<<"/v1/sessions">>, slg_gateway_account_handler, login},
        {<<"/v1/sessions/refresh">>, slg_gateway_account_handler, refresh},
        {<<"/v1/sessions/current">>, slg_gateway_account_handler, logout},
        {<<"/v1/registrations/:id">>, slg_gateway_registration_handler, #{}},
        %% 旧路径仅作为兼容别名；新客户端与文档统一使用上面的资源式路径。
        {<<"/v1/account/register">>, slg_gateway_account_handler, register},
        {<<"/v1/account/login">>, slg_gateway_account_handler, login},
        {<<"/v1/account/refresh">>, slg_gateway_account_handler, refresh},
        {<<"/v1/game/ws">>, slg_gateway_ws_handler, #{}}
    ]}]),
    %% 同时限制监听地址和连接总数；请求级认证并发另由 auth_limiter 控制。
    TransportOptions = #{socket_opts => [{ip, slg_gateway_config:http_bind_ip()},
        {port, slg_gateway_config:http_port()}],
        max_connections => slg_gateway_config:max_connections()},
    ProtocolOptions = #{env => #{dispatch => Dispatch}},
    case cowboy:start_clear(?LISTENER, TransportOptions, ProtocolOptions) of
        {ok, ListenerPid} -> {ok, #{listener_pid => ListenerPid, port => ranch:get_port(?LISTENER)}};
        {error, Reason} -> {stop, {listener_start_failed, Reason}}
    end.

handle_call(port, _From, State) -> {reply, {ok, maps:get(port, State)}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

handle_cast(_Request, State) -> {noreply, State}.
handle_info(_Info, State) -> {noreply, State}.

terminate(_Reason, _State) ->
    _ = cowboy:stop_listener(?LISTENER),
    ok.
