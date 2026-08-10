-module(slg_player_metrics).
-behaviour(gen_server).

%% @doc 监视受监督玩家进程并维护本节点 gauge。
%% registry 位于 session supervisor 之前；自身重启会连带重建玩家进程，防止监控集合与实际进程分叉。

-export([start_link/0, process_started/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec process_started(pid()) -> ok.
process_started(Pid) -> gen_server:call(?MODULE, {process_started, Pid}, 1000).

-spec init([]) -> {ok, map()}.
init([]) ->
    _ = prometheus_gauge:declare([{name, slg_player_online_processes},
        {help, "Number of supervised player processes on this node."}]),
    _ = prometheus_gauge:set(slg_player_online_processes, 0),
    {ok, #{monitors => #{}}}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call({process_started, Pid}, _From, State = #{monitors := Monitors}) ->
    case maps:is_key(Pid, Monitors) of
        true -> {reply, ok, State};
        false ->
            Monitor = erlang:monitor(process, Pid),
            _ = prometheus_gauge:inc(slg_player_online_processes),
            {reply, ok, State#{monitors := Monitors#{Pid => Monitor}}}
    end;
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info({'DOWN', Monitor, process, Pid, _Reason}, State = #{monitors := Monitors}) ->
    case maps:find(Pid, Monitors) of
        {ok, Monitor} ->
            _ = prometheus_gauge:dec(slg_player_online_processes),
            {noreply, State#{monitors := maps:remove(Pid, Monitors)}};
        _ -> {noreply, State}
    end;
handle_info(_Info, State) -> {noreply, State}.
