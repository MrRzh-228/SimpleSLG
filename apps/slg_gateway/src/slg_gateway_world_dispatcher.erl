-module(slg_gateway_world_dispatcher).
-behaviour(gen_server).

%% @doc map.view 全局 admission owner。它只做本地 child 启动和计数，不执行网络 I/O；
%% 每个 child 同时由 dynamic supervisor 管理并被本进程 monitor，异常退出也会释放配额。
-export([start_link/0, request/3, health/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec request(pid(), binary(), [term()]) -> ok | {error, busy | unavailable}.
request(ReplyTo, RequestId, Args) ->
    try gen_server:call(?MODULE, {request, ReplyTo, RequestId, Args}, 100) of
        Reply -> Reply
    catch
        exit:_ -> {error, unavailable}
    end.

-spec health() -> map().
health() -> gen_server:call(?MODULE, health, 100).

-spec init([]) -> {ok, map()}.
init([]) -> {ok, #{workers => #{}, max => slg_gateway_config:world_max_in_flight()}}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call({request, ReplyTo, RequestId, Args}, _From,
        State = #{workers := Workers, max := Max}) when map_size(Workers) < Max ->
    case slg_gateway_world_request_sup:start_request(ReplyTo, RequestId, Args) of
        {ok, Pid} ->
            Monitor = erlang:monitor(process, Pid),
            {reply, ok, State#{workers := Workers#{Monitor => Pid}}};
        {error, _Reason} -> {reply, {error, unavailable}, State}
    end;
handle_call({request, _ReplyTo, _RequestId, _Args}, _From, State) ->
    {reply, {error, busy}, State};
handle_call(health, _From, State = #{workers := Workers, max := Max}) ->
    {reply, #{in_flight => map_size(Workers), max_in_flight => Max}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State = #{workers := Workers}) ->
    {noreply, State#{workers := maps:remove(Monitor, Workers)}};
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, _State) -> ok.
