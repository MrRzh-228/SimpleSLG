-module(slg_store_redis_slot).
-behaviour(gen_server).

%% @doc Redis 连接及其真实可用状态的 owner。
%% eredis 断线重连时进程仍可能存活，因此 readiness 必须由有界 PING 探测确认，不能只看 PID。

-export([start_link/1, connection/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-type state() :: #{
    index := pos_integer(),
    connection := pid(),
    ready := boolean(),
    probe := undefined | {reference(), reference()},
    probe_timer => reference()
}.

-spec start_link(pos_integer()) -> gen_server:start_ret().
start_link(Index) -> gen_server:start_link(?MODULE, Index, []).

-spec connection(pid()) -> {true, pid()} | false.
connection(Slot) ->
    try gen_server:call(Slot, connection, 100) of
        {ok, Connection} -> {true, Connection};
        {error, unavailable} -> false
    catch
        exit:_ -> false
    end.

-spec init(pos_integer()) -> {ok, state()} | {stop, term()}.
init(Index) ->
    process_flag(trap_exit, true),
    case eredis:start_link(slg_store_config:redis_options()) of
        {ok, Connection} ->
            self() ! probe,
            {ok, #{index => Index, connection => Connection, ready => false, probe => undefined}};
        {error, Reason} -> {stop, {redis_start_failed, Reason}}
    end.

-spec handle_call(term(), gen_server:from(), state()) -> {reply, term(), state()}.
handle_call(connection, _From, #{connection := Connection, ready := true} = State) ->
    case is_process_alive(Connection) of
        true -> {reply, {ok, Connection}, State};
        false -> {reply, {error, unavailable}, State#{ready => false}}
    end;
handle_call(connection, _From, State) -> {reply, {error, unavailable}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), state()) -> {noreply, state()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), state()) -> {noreply, state()} | {stop, term(), state()}.
handle_info(probe, #{probe := undefined, connection := Connection} = State) ->
    %% 探测可能等待网络超时，放到受监视短任务中，避免阻塞 slot callback。
    Parent = self(),
    ResultRef = make_ref(),
    {_Pid, MonitorRef} = spawn_monitor(fun() -> probe(Parent, ResultRef, Connection) end),
    {noreply, State#{probe => {ResultRef, MonitorRef}}};
handle_info({redis_probe_result, ResultRef, Result},
        #{probe := {ResultRef, MonitorRef}} = State) ->
    erlang:demonitor(MonitorRef, [flush]),
    {noreply, schedule_probe(State#{ready => probe_succeeded(Result), probe => undefined})};
handle_info({'DOWN', MonitorRef, process, _Pid, _Reason},
        #{probe := {_ResultRef, MonitorRef}} = State) ->
    {noreply, schedule_probe(State#{ready => false, probe => undefined})};
handle_info({'EXIT', Connection, Reason}, #{connection := Connection} = State) ->
    %% 底层连接彻底退出时让永久 slot 一并退出，由 supervisor 重建完整所有权关系。
    {stop, {redis_connection_down, Reason}, State#{ready => false}};
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), state()) -> ok.
terminate(_Reason, State) ->
    maybe_cancel_timer(maps:get(probe_timer, State, undefined)),
    Connection = maps:get(connection, State),
    unlink(Connection),
    try eredis:stop(Connection)
    catch exit:_ -> ok
    end,
    ok.

-spec probe(pid(), reference(), pid()) -> ok.
probe(Parent, ResultRef, Connection) ->
    Timeout = min(1000, slg_store_config:query_timeout()),
    Result = try eredis:q(Connection, [<<"PING">>], Timeout)
    catch exit:_ -> {error, no_connection}
    end,
    Parent ! {redis_probe_result, ResultRef, Result},
    ok.

-spec probe_succeeded(term()) -> boolean().
probe_succeeded({ok, <<"PONG">>}) -> true;
probe_succeeded(_Result) -> false.

-spec schedule_probe(state()) -> state().
schedule_probe(State) ->
    TimerRef = erlang:send_after(slg_store_config:reconnect_interval(), self(), probe),
    State#{probe_timer => TimerRef}.

-spec maybe_cancel_timer(undefined | reference()) -> ok.
maybe_cancel_timer(undefined) -> ok;
maybe_cancel_timer(TimerRef) ->
    _ = erlang:cancel_timer(TimerRef),
    ok.
