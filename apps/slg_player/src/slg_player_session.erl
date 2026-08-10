-module(slg_player_session).
-behaviour(gen_server).

%% @doc 单个在线玩家的串行状态 owner。
%% 进程只缓存可从 MySQL 重建的快照；连接 PID 仅用于当前节点生命周期内顶号通知，绝不持久化。

-export([start_link/1, attach/2, detach/2, snapshot/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link(pos_integer()) -> gen_server:start_ret().
start_link(PlayerId) -> gen_server:start_link(?MODULE, PlayerId, []).

-spec attach(pid(), pid()) -> {ok, map()} | {error, map()}.
attach(PlayerPid, ConnectionPid) ->
    safe_call(PlayerPid, {attach, ConnectionPid}).

-spec detach(pid(), pid()) -> ok.
detach(PlayerPid, ConnectionPid) -> gen_server:cast(PlayerPid, {detach, ConnectionPid}).

-spec snapshot(pid()) -> {ok, map()} | {error, map()}.
snapshot(PlayerPid) -> safe_call(PlayerPid, snapshot).

-spec init(pos_integer()) -> {ok, map()} | {stop, term()}.
init(PlayerId) ->
    OwnerId = slg_player_config:owner_instance_id(),
    Duration = slg_player_config:lease_duration_seconds(),
    StartedAt = erlang:monotonic_time(millisecond),
    case slg_player_repository:acquire_lease(PlayerId, OwnerId, Duration) of
        {ok, Epoch} -> load(PlayerId, OwnerId, Epoch,
            StartedAt + Duration * 1000);
        {error, Reason} -> {stop, {player_lease_acquire_failed, Reason}}
    end.

-spec handle_call(term(), gen_server:from(), map()) ->
    {reply, term(), map()} | {stop, term(), term(), map()}.
handle_call({attach, ConnectionPid}, _From, State) when is_pid(ConnectionPid) ->
    with_valid_lease(State, fun() ->
        State1 = replace_connection(ConnectionPid, State),
        {reply, {ok, maps:get(snapshot, State1)}, State1}
    end);
handle_call(snapshot, _From, State) ->
    with_valid_lease(State, fun() ->
        {reply, {ok, maps:get(snapshot, State)}, State}
    end);
handle_call(_Request, _From, State) ->
    {reply, {error, slg_player_error:new(validation, unsupported_player_command)}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast({detach, ConnectionPid}, State = #{connection_pid := ConnectionPid}) ->
    {noreply, clear_connection(State)};
handle_cast({detach, _OtherPid}, State) -> {noreply, State};
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()} | {stop, term(), map()}.
handle_info({'DOWN', Monitor, process, ConnectionPid, _Reason},
        State = #{connection_monitor := Monitor, connection_pid := ConnectionPid}) ->
    {noreply, State#{connection_pid := undefined, connection_monitor := undefined}};
handle_info(renew_lease, State = #{player_id := PlayerId, owner_instance_id := OwnerId,
        lease_epoch := Epoch}) ->
    Duration = slg_player_config:lease_duration_seconds(),
    StartedAt = erlang:monotonic_time(millisecond),
    case slg_player_repository:renew_lease(PlayerId, OwnerId, Epoch, Duration) of
        {ok, Epoch} ->
            Timer = schedule_renewal(),
            {noreply, State#{lease_deadline_ms := StartedAt + Duration * 1000,
                lease_timer := Timer}};
        {error, _Reason} ->
            %% 任意续租失败都 fail-closed；下一次 facade 调用会在依赖恢复后启动新 owner。
            {stop, {shutdown, player_lease_lost}, State}
    end;
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, State) ->
    clear_monitor(maps:get(connection_monitor, State, undefined)),
    cancel_timer(maps:get(lease_timer, State, undefined)),
    %% 不在 terminate callback 中阻塞访问 MySQL；异常退出依靠 UTC lease 到期接管。
    ok.

-spec load(pos_integer(), binary(), pos_integer(), integer()) -> {ok, map()} | {stop, term()}.
load(PlayerId, OwnerId, Epoch, LeaseDeadline) ->
    case slg_player_repository:load_snapshot(PlayerId) of
        {ok, Snapshot} ->
            %% global 仅发布可重建位置；即使网络分区形成多个视图，MySQL lease 仍只允许一个进程服务。
            yes = global:re_register_name(global_name(PlayerId), self()),
            ok = slg_player_metrics:process_started(self()),
            Timer = schedule_renewal(),
            {ok, #{player_id => PlayerId, snapshot => Snapshot,
                connection_pid => undefined, connection_monitor => undefined,
                owner_instance_id => OwnerId, lease_epoch => Epoch,
                lease_deadline_ms => LeaseDeadline, lease_timer => Timer}};
        {error, Reason} ->
            ok = slg_player_repository:release_lease(PlayerId, OwnerId, Epoch),
            {stop, {player_restore_failed, Reason}}
    end.

-spec with_valid_lease(map(), fun(() -> tuple())) -> tuple().
with_valid_lease(State = #{lease_deadline_ms := Deadline}, Fun) ->
    case erlang:monotonic_time(millisecond) < Deadline of
        true -> Fun();
        false ->
            Error = slg_player_error:new(not_owner, player_lease_expired, true),
            {stop, {shutdown, player_lease_expired}, {error, Error}, State}
    end.

-spec safe_call(pid(), term()) -> {ok, map()} | {error, map()}.
safe_call(PlayerPid, Request) ->
    try gen_server:call(PlayerPid, Request, 5000) of
        Reply -> Reply
    catch
        exit:_ -> {error, slg_player_error:new(retryable,
            player_process_unavailable, true)}
    end.

-spec schedule_renewal() -> reference().
schedule_renewal() ->
    erlang:send_after(slg_player_config:lease_renew_interval_ms(), self(), renew_lease).

-spec cancel_timer(undefined | reference()) -> ok.
cancel_timer(undefined) -> ok;
cancel_timer(Timer) ->
    _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
    ok.

-spec replace_connection(pid(), map()) -> map().
replace_connection(ConnectionPid, State = #{connection_pid := ConnectionPid}) -> State;
replace_connection(ConnectionPid, State) ->
    PlayerId = maps:get(player_id, State),
    case maps:get(connection_pid, State, undefined) of
        OldPid when is_pid(OldPid) ->
            OldPid ! {slg_session_replaced, PlayerId},
            ok;
        undefined -> ok
    end,
    clear_monitor(maps:get(connection_monitor, State, undefined)),
    Monitor = erlang:monitor(process, ConnectionPid),
    State#{connection_pid := ConnectionPid, connection_monitor := Monitor}.

-spec clear_connection(map()) -> map().
clear_connection(State) ->
    clear_monitor(maps:get(connection_monitor, State, undefined)),
    State#{connection_pid := undefined, connection_monitor := undefined}.

-spec clear_monitor(undefined | reference()) -> ok.
clear_monitor(undefined) -> ok;
clear_monitor(Monitor) ->
    _ = erlang:demonitor(Monitor, [flush]),
    ok.

-spec global_name(pos_integer()) -> {slg_player, pos_integer()}.
global_name(PlayerId) -> {slg_player, PlayerId}.
