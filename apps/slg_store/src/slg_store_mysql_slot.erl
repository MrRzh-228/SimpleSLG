-module(slg_store_mysql_slot).
-behaviour(gen_server).

%% @doc 一个可自恢复的 MySQL 连接槽位。
%% 建连在受监视短任务中执行，slot 只在确认接管后成为连接 owner，避免重启期间泄漏孤儿连接。

-export([start_link/1, connection/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-type state() :: #{
    index := pos_integer(),
    connection := undefined | pid(),
    connector := undefined | {pid(), reference(), reference()}
}.

-spec start_link(pos_integer()) -> gen_server:start_ret().
start_link(Index) -> gen_server:start_link(?MODULE, Index, []).

-spec connection(pid()) -> {true, pid()} | false.
connection(Slot) ->
    try gen_server:call(Slot, connection, 1000) of
        {ok, Connection} -> {true, Connection};
        {error, unavailable} -> false
    catch
        exit:_ -> false
    end.

-spec init(pos_integer()) -> {ok, state()}.
init(Index) ->
    process_flag(trap_exit, true),
    self() ! connect,
    {ok, #{index => Index, connection => undefined, connector => undefined}}.

-spec handle_call(term(), gen_server:from(), state()) -> {reply, term(), state()}.
handle_call(connection, _From, #{connection := Connection} = State) when is_pid(Connection) ->
    {reply, {ok, Connection}, State};
handle_call(connection, _From, State) ->
    {reply, {error, unavailable}, State};
handle_call(_Request, _From, State) ->
    {reply, {error, unsupported}, State}.

-spec handle_cast(term(), state()) -> {noreply, state()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), state()) -> {noreply, state()}.
handle_info(connect, #{connection := undefined, connector := undefined} = State) ->
    Parent = self(),
    ResultRef = make_ref(),
    {ConnectorPid, MonitorRef} = spawn_monitor(fun() -> connect(Parent, ResultRef) end),
    {noreply, State#{connector => {ConnectorPid, ResultRef, MonitorRef}}};
handle_info({mysql_connected, ResultRef, {ok, Connection}},
        #{connector := {ConnectorPid, ResultRef, MonitorRef}} = State) ->
    %% 先由 slot link 连接，再通知 connector 解除其 link，保证交接期间始终存在活 owner。
    erlang:demonitor(MonitorRef, [flush]),
    link(Connection),
    ConnectorPid ! {mysql_connection_accepted, ResultRef},
    logger:notice("mysql connection established", #{slot => maps:get(index, State)}),
    {noreply, State#{connection => Connection, connector => undefined}};
handle_info({mysql_connected, ResultRef, {error, Reason}},
        #{connector := {_ConnectorPid, ResultRef, MonitorRef}} = State) ->
    erlang:demonitor(MonitorRef, [flush]),
    schedule_reconnect(Reason, State),
    {noreply, State#{connector => undefined}};
handle_info({'DOWN', MonitorRef, process, _Pid, Reason},
        #{connector := {_ConnectorPid, _ResultRef, MonitorRef}} = State) ->
    schedule_reconnect({connector_down, Reason}, State),
    {noreply, State#{connector => undefined}};
handle_info({'EXIT', Connection, Reason}, #{connection := Connection} = State) ->
    schedule_reconnect(Reason, State),
    {noreply, State#{connection => undefined}};
handle_info(_Info, State) ->
    {noreply, State}.

-spec terminate(term(), state()) -> ok.
terminate(_Reason, #{connection := Connection}) when is_pid(Connection) ->
    unlink(Connection),
    try mysql:stop(Connection, 1000)
    catch exit:_ -> ok
    end,
    ok;
terminate(_Reason, _State) -> ok.

-spec connect(pid(), reference()) -> ok.
connect(Parent, ResultRef) ->
    %% connector 同时监视 parent；若 parent 在建连完成前死亡，由 connector 主动关闭新连接。
    ParentMonitor = erlang:monitor(process, Parent),
    Result = mysql:start_link(slg_store_config:mysql_options()),
    case Result of
        {ok, Connection} ->
            _ = Parent ! {mysql_connected, ResultRef, Result},
            await_handoff(ParentMonitor, ResultRef, Connection);
        _ ->
            erlang:demonitor(ParentMonitor, [flush]),
            _ = Parent ! {mysql_connected, ResultRef, Result},
            ok
    end,
    ok.

-spec await_handoff(reference(), reference(), pid()) -> ok.
await_handoff(ParentMonitor, ResultRef, Connection) ->
    %% 未收到接管确认或 parent 死亡时绝不遗留长生命周期连接。
    receive
        {mysql_connection_accepted, ResultRef} ->
            erlang:demonitor(ParentMonitor, [flush]),
            unlink(Connection),
            ok;
        {'DOWN', ParentMonitor, process, _Parent, _Reason} ->
            stop_connection(Connection)
    after 5000 ->
        erlang:demonitor(ParentMonitor, [flush]),
        stop_connection(Connection)
    end.

-spec stop_connection(pid()) -> ok.
stop_connection(Connection) ->
    try mysql:stop(Connection, 1000)
    catch exit:_ -> ok
    end.

-spec schedule_reconnect(term(), state()) -> reference().
schedule_reconnect(Reason, State) ->
    logger:warning("mysql connection unavailable; retry scheduled", #{
        slot => maps:get(index, State),
        reason => safe_reason(Reason)
    }),
    erlang:send_after(slg_store_config:reconnect_interval(), self(), connect).

-spec safe_reason(term()) -> term().
safe_reason({error, Reason}) -> safe_reason(Reason);
safe_reason({tcp, Reason}) -> {tcp, Reason};
safe_reason(timeout) -> timeout;
safe_reason(econnrefused) -> econnrefused;
safe_reason(normal) -> normal;
safe_reason(_Reason) -> connection_failed.
