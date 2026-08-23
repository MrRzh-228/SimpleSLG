-module(slg_gateway_session_metrics).
-behaviour(gen_server).

%% @doc 监视已认证 WebSocket 并维护本节点 gauge；异常断开通过 DOWN 回收，不依赖 Cowboy terminate。

-export([start_link/0, authenticated/1, disconnected/1, scheduler_readiness/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec authenticated(pid()) -> ok.
authenticated(Pid) -> gen_server:call(?MODULE, {authenticated, Pid}, 1000).

-spec disconnected(pid()) -> ok.
disconnected(Pid) -> gen_server:cast(?MODULE, {disconnected, Pid}).

-spec init([]) -> {ok, map()}.
init([]) ->
    _ = prometheus_gauge:declare([{name, slg_gateway_authenticated_websockets},
        {help, "Number of authenticated WebSocket connections on this gateway."}]),
    _ = prometheus_gauge:set(slg_gateway_authenticated_websockets, 0),
    _ = prometheus_gauge:declare([{name, slg_gateway_scheduler_nodes},
        {help, "Scheduler nodes visible to Gateway service discovery."}]),
    _ = prometheus_gauge:declare([{name, slg_gateway_scheduler_ready},
        {help, "Whether a scheduler passed the bounded deep readiness probe."}]),
    {ok, #{monitors => #{}}}.

%% readiness 只输出低基数聚合值，节点名称和存储错误不进入 label。
-spec scheduler_readiness(non_neg_integer(), boolean()) -> ok.
scheduler_readiness(NodeCount, Ready) ->
    try
        _ = prometheus_gauge:set(slg_gateway_scheduler_nodes, NodeCount),
        _ = prometheus_gauge:set(slg_gateway_scheduler_ready,
            case Ready of true -> 1; false -> 0 end),
        ok
    catch
        _:_ -> ok
    end.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call({authenticated, Pid}, _From, State = #{monitors := Monitors}) ->
    case maps:is_key(Pid, Monitors) of
        true -> {reply, ok, State};
        false ->
            Monitor = erlang:monitor(process, Pid),
            _ = prometheus_gauge:inc(slg_gateway_authenticated_websockets),
            {reply, ok, State#{monitors := Monitors#{Pid => Monitor}}}
    end;
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast({disconnected, Pid}, State) -> {noreply, remove(Pid, State)};
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info({'DOWN', Monitor, process, Pid, _Reason}, State = #{monitors := Monitors}) ->
    case maps:find(Pid, Monitors) of
        {ok, Monitor} -> {noreply, remove(Pid, State)};
        _ -> {noreply, State}
    end;
handle_info(_Info, State) -> {noreply, State}.

-spec remove(pid(), map()) -> map().
remove(Pid, State = #{monitors := Monitors}) ->
    case maps:take(Pid, Monitors) of
        {Monitor, Rest} ->
            _ = erlang:demonitor(Monitor, [flush]),
            _ = prometheus_gauge:dec(slg_gateway_authenticated_websockets),
            State#{monitors := Rest};
        error -> State
    end.
