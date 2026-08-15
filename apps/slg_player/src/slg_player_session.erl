-module(slg_player_session).
-behaviour(gen_server).

%% @doc 单个在线玩家的串行状态 owner。
%% 进程只缓存可从 MySQL 重建的快照；连接 PID 仅用于当前节点生命周期内顶号通知，绝不持久化。

-export([start_link/1, attach/2, detach/2, snapshot/1, upgrade_building/2,
    building_completed/2]).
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

-spec upgrade_building(pid(), map()) -> {ok, map()} | {error, map()}.
upgrade_building(PlayerPid, Command) -> safe_call(PlayerPid, {upgrade_building, Command}).

%% task 完成由 scheduler 驱动，不经过玩家命令；使用 cast 避免完成 worker 等待在线进程。
-spec building_completed(pid(), map()) -> ok.
building_completed(PlayerPid, Completion) ->
    gen_server:cast(PlayerPid, {building_completed, Completion}).

-spec init(pos_integer()) -> {ok, map()} | {stop, term()}.
init(PlayerId) ->
    OwnerInstanceId = slg_player_config:owner_instance_id(),
    OwnerId = slg_player_config:new_session_owner_id(),
    Duration = slg_player_config:lease_duration_seconds(),
    StartedAt = erlang:monotonic_time(millisecond),
    case slg_player_repository:acquire_session_lease(
            PlayerId, OwnerInstanceId, OwnerId, Duration) of
        {ok, Epoch} -> load(PlayerId, OwnerId, Epoch,
            StartedAt + Duration * 1000);
        {error, Reason} -> {stop, {player_lease_acquire_failed, Reason}}
    end.

-spec handle_call(term(), gen_server:from(), map()) ->
    {reply, term(), map()} | {noreply, map()} | {stop, term(), term(), map()}.
handle_call({attach, ConnectionPid}, From, State) when is_pid(ConnectionPid) ->
    handle_io_request({attach, ConnectionPid}, From, State);
handle_call(snapshot, From, State) ->
    handle_io_request(snapshot, From, State);
handle_call({upgrade_building, Command}, From, State) when is_map(Command) ->
    handle_upgrade_request(Command, From, State);
handle_call(_Request, _From, State) ->
    {reply, {error, slg_player_error:new(validation, unsupported_player_command)}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast({detach, ConnectionPid}, State = #{connection_pid := ConnectionPid}) ->
    {noreply, clear_connection(State)};
handle_cast({detach, _OtherPid}, State) -> {noreply, State};
handle_cast({building_completed, Completion}, State = #{snapshot := Snapshot}) when is_map(Completion) ->
    %% 只更新可重建缓存。持久化完成已先提交，即使通知丢失，owner 重启会从 MySQL 加载正确快照。
    Buildings = slg_player_building:merge_completion(Completion, maps:get(buildings, Snapshot)),
    {noreply, State#{snapshot := Snapshot#{buildings := Buildings}}};
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()} | {stop, term(), map()}.
handle_info({'DOWN', Monitor, process, ConnectionPid, _Reason},
        State = #{connection_monitor := Monitor, connection_pid := ConnectionPid}) ->
    {noreply, State#{connection_pid := undefined, connection_monitor := undefined}};
handle_info({'DOWN', Monitor, process, WorkerPid, Reason},
        State = #{io_task := #{monitor := Monitor, pid := WorkerPid, kind := Kind}}) ->
    handle_io_worker_down(Kind, Reason, clear_io_task(State));
handle_info({slg_player_io_result, Ref, Result},
        State = #{io_task := #{ref := Ref, kind := Kind}}) ->
    State1 = clear_io_task(State),
    handle_io_result(Kind, Result, State1);
handle_info(renew_lease, State = #{io_task := undefined}) ->
    State1 = State#{lease_timer := undefined},
    case start_renewal_task(State1) of
        {ok, State2} -> {noreply, State2};
        {error, _Error, State2} -> {stop, {shutdown, player_lease_lost}, State2}
    end;
handle_info(renew_lease, State = #{io_task := #{kind := Kind}})
        when Kind =:= settlement; Kind =:= upgrade ->
    %% 续租不能与结算并发争抢 lease 行；标记后由结算结果串行启动，owner mailbox 保持可服务。
    {noreply, State#{lease_timer := undefined, renewal_pending := true}};
handle_info(renew_lease, State = #{io_task := #{kind := renewal}}) ->
    %% 取消/投递边界可能留下一个旧 timer 消息，正在进行的续租已覆盖它。
    {noreply, State#{lease_timer := undefined}};
handle_info({slg_player_io_result, _StaleRef, _Result}, State) ->
    {noreply, State};
handle_info({'DOWN', _Monitor, process, _Pid, _Reason}, State) ->
    {noreply, State};
handle_info(_Info, State) -> {noreply, State}.

-spec handle_io_request(snapshot | {attach, pid()}, gen_server:from(), map()) ->
    {reply, term(), map()} | {noreply, map()} | {stop, term(), term(), map()}.
handle_io_request(Request, From, State = #{lease_deadline_ms := Deadline}) ->
    case erlang:monotonic_time(millisecond) < Deadline of
        false ->
            Error = slg_player_error:new(not_owner, player_lease_expired, true),
            {stop, {shutdown, player_lease_expired}, {error, Error}, State};
        true -> enqueue_io_request(Request, From, State)
    end.

-spec enqueue_io_request(snapshot | {attach, pid()}, gen_server:from(), map()) ->
    {reply, term(), map()} | {noreply, map()}.
enqueue_io_request(Request, From, State = #{pending_request_count := Count}) ->
    case Count >= slg_player_config:max_pending_io_requests() of
        true ->
            {reply, {error, slg_player_error:new(retryable,
                player_io_backpressure, true)}, State};
        false ->
            Pending = maps:get(pending_requests, State),
            State1 = State#{pending_requests := [{Request, From} | Pending],
                pending_request_count := Count + 1},
            case maps:get(io_task, State1) of
                undefined ->
                    case start_settlement_task(State1) of
                        {ok, State2} -> {noreply, State2};
                        {error, Error, State2} ->
                            {noreply, reply_pending_error(Error, State2)}
                    end;
                _Task -> {noreply, State1}
            end
    end.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, State) ->
    clear_monitor(maps:get(connection_monitor, State, undefined)),
    clear_monitor(io_monitor(State)),
    cancel_timer(maps:get(lease_timer, State, undefined)),
    %% temporary I/O worker 受 supervisor 管理且受 query timeout 约束；owner 退出后迟到结果被丢弃，
    %% 写入仍必须通过 repository 的 DB lease 末尾校验，不在 terminate callback 中阻塞清理。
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
                lease_deadline_ms => LeaseDeadline, lease_timer => Timer,
                io_task => undefined, pending_requests => [], pending_request_count => 0,
                renewal_pending => false, upgrade_from => undefined}};
        {error, Reason} ->
            ok = slg_player_repository:release_lease(PlayerId, OwnerId, Epoch),
            {stop, {player_restore_failed, Reason}}
    end.

-spec start_settlement_task(map()) -> {ok, map()} | {error, map(), map()}.
start_settlement_task(State = #{player_id := PlayerId, owner_instance_id := OwnerId,
        lease_epoch := Epoch}) ->
    Operation = {settle_resources, PlayerId, OwnerId, Epoch, slg_core_api:utc_seconds()},
    start_io_task(settlement, Operation, State).

-spec start_renewal_task(map()) -> {ok, map()} | {error, map(), map()}.
start_renewal_task(State = #{player_id := PlayerId, owner_instance_id := OwnerId,
        lease_epoch := Epoch}) ->
    Duration = slg_player_config:lease_duration_seconds(),
    Operation = {renew_lease, PlayerId, OwnerId, Epoch, Duration},
    start_io_task(renewal, Operation, State#{renewal_pending := false}).

-spec start_upgrade_task(map(), map(), gen_server:from()) -> {ok, map()} | {error, map(), map()}.
start_upgrade_task(Command, State = #{player_id := PlayerId, owner_instance_id := OwnerId,
        lease_epoch := Epoch}, From) ->
    Operation = {start_building_upgrade, PlayerId, OwnerId, Epoch, Command,
        slg_core_api:utc_seconds()},
    start_io_task(upgrade, Operation, State#{upgrade_from := From}).

-spec start_io_task(settlement | renewal | upgrade, term(), map()) ->
    {ok, map()} | {error, map(), map()}.
start_io_task(Kind, Operation, State) ->
    Ref = make_ref(),
    StartedAt = erlang:monotonic_time(millisecond),
    case slg_player_io_sup:start_task(self(), Ref, Operation) of
        {ok, WorkerPid} ->
            Monitor = erlang:monitor(process, WorkerPid),
            {ok, State#{io_task := #{kind => Kind, ref => Ref, pid => WorkerPid,
                monitor => Monitor, started_at_ms => StartedAt}}};
        {error, _Reason} ->
            Error = slg_player_error:new(retryable, player_io_worker_unavailable, true),
            {error, Error, State}
    end.

-spec handle_io_result(settlement | renewal | upgrade, term(), map()) ->
    {noreply, map()} | {stop, term(), map()}.
handle_io_result(settlement, {ok, #{resources := Resources, troops := Troops}},
        State = #{snapshot := Snapshot})
        when is_list(Resources), is_list(Troops) ->
    %% snapshot 请求必须合并 MySQL 刚读取的 troops；world 行军完成不经过玩家进程，
    %% 不能依赖旧缓存或异步事件抵达顺序来更新部队坐标。
    Snapshot1 = Snapshot#{resources := Resources, troops := Troops},
    State1 = reply_pending_success(State#{snapshot := Snapshot1}),
    case lease_deadline_valid(State1) of
        false -> {stop, {shutdown, player_lease_expired}, State1};
        true -> maybe_start_pending_renewal(State1)
    end;
handle_io_result(settlement, {error, Error = #{class := not_owner}}, State) ->
    %% DB fencing 一旦判定失去 epoch，所有合并请求得到同一事实，随后旧 owner 立即退出。
    State1 = reply_pending_error(Error, State),
    {stop, {shutdown, player_lease_lost}, State1};
handle_io_result(settlement, {error, Error}, State) when is_map(Error) ->
    maybe_start_pending_renewal(reply_pending_error(Error, State));
handle_io_result(settlement, _InvalidResult, State) ->
    Error = slg_player_error:new(internal, invalid_player_io_result),
    maybe_start_pending_renewal(reply_pending_error(Error, State));
handle_io_result(renewal, {ok, Epoch}, State = #{lease_epoch := Epoch}) ->
    Duration = slg_player_config:lease_duration_seconds(),
    Timer = schedule_renewal(),
    State1 = State#{lease_deadline_ms := erlang:monotonic_time(millisecond) +
        Duration * 1000, lease_timer := Timer, renewal_pending := false},
    maybe_start_waiting_settlement(State1);
handle_io_result(renewal, {error, Error}, State) when is_map(Error) ->
    State1 = reply_pending_error(Error, State),
    %% 续租失败结果不确定时也 fail-closed，不能继续接受玩家写入。
    {stop, {shutdown, player_lease_lost}, State1};
handle_io_result(renewal, _InvalidResult, State) ->
    Error = slg_player_error:new(retryable, player_lease_renew_failed, true),
    {stop, {shutdown, player_lease_lost}, reply_pending_error(Error, State)};
handle_io_result(upgrade, {ok, Result = #{building := Building, resources := Resources}},
        State = #{snapshot := Snapshot, upgrade_from := From}) when is_map(Building), is_list(Resources) ->
    Snapshot1 = Snapshot#{resources := Resources,
        buildings := replace_building(Building, maps:get(buildings, Snapshot))},
    gen_server:reply(From, {ok, Result}),
    maybe_start_pending_renewal(State#{snapshot := Snapshot1, upgrade_from := undefined});
handle_io_result(upgrade, {error, Error}, State = #{upgrade_from := From}) when is_map(Error) ->
    gen_server:reply(From, {error, Error}),
    maybe_start_pending_renewal(State#{upgrade_from := undefined});
handle_io_result(upgrade, _InvalidResult, State = #{upgrade_from := From}) ->
    Error = slg_player_error:new(internal, invalid_player_io_result),
    gen_server:reply(From, {error, Error}),
    maybe_start_pending_renewal(State#{upgrade_from := undefined}).

-spec handle_io_worker_down(settlement | renewal | upgrade, term(), map()) ->
    {noreply, map()} | {stop, term(), map()}.
handle_io_worker_down(renewal, _Reason, State) ->
    Error = slg_player_error:new(retryable, player_io_worker_failed, true),
    {stop, {shutdown, player_lease_lost}, reply_pending_error(Error, State)};
handle_io_worker_down(settlement, _Reason,
        State = #{renewal_pending := RenewalPending}) ->
    Error = slg_player_error:new(retryable, player_io_worker_failed, true),
    State1 = reply_pending_error(Error, State),
    case RenewalPending of
        true -> maybe_start_pending_renewal(State1);
        false -> {noreply, State1}
    end;
handle_io_worker_down(upgrade, _Reason, State = #{upgrade_from := From}) ->
    Error = slg_player_error:new(retryable, player_io_worker_failed, true),
    gen_server:reply(From, {error, Error}),
    maybe_start_pending_renewal(State#{upgrade_from := undefined}).

-spec handle_upgrade_request(map(), gen_server:from(), map()) ->
    {reply, term(), map()} | {noreply, map()} | {stop, term(), term(), map()}.
handle_upgrade_request(Command, From, State = #{lease_deadline_ms := Deadline, io_task := undefined}) ->
    case erlang:monotonic_time(millisecond) < Deadline of
        false ->
            Error = slg_player_error:new(not_owner, player_lease_expired, true),
            {stop, {shutdown, player_lease_expired}, {error, Error}, State};
        true ->
            case start_upgrade_task(Command, State, From) of
                {ok, State1} -> {noreply, State1};
                {error, Error, State1} -> {reply, {error, Error}, State1}
            end
    end;
handle_upgrade_request(_Command, _From, State) ->
    {reply, {error, slg_player_error:new(retryable, player_io_backpressure, true)}, State}.

-spec maybe_start_pending_renewal(map()) -> {noreply, map()} | {stop, term(), map()}.
maybe_start_pending_renewal(State = #{renewal_pending := false}) -> {noreply, State};
maybe_start_pending_renewal(State) ->
    case start_renewal_task(State) of
        {ok, State1} -> {noreply, State1};
        {error, _Error, State1} -> {stop, {shutdown, player_lease_lost}, State1}
    end.

-spec maybe_start_waiting_settlement(map()) -> {noreply, map()}.
maybe_start_waiting_settlement(State = #{pending_request_count := 0}) -> {noreply, State};
maybe_start_waiting_settlement(State) ->
    case start_settlement_task(State) of
        {ok, State1} -> {noreply, State1};
        {error, Error, State1} -> {noreply, reply_pending_error(Error, State1)}
    end.

-spec reply_pending_success(map()) -> map().
reply_pending_success(State = #{snapshot := Snapshot, pending_requests := Pending}) ->
    State1 = State#{pending_requests := [], pending_request_count := 0},
    lists:foldl(fun
        ({snapshot, From}, Acc) ->
            gen_server:reply(From, {ok, Snapshot}),
            Acc;
        ({{attach, ConnectionPid}, From}, Acc) ->
            Acc1 = replace_connection(ConnectionPid, Acc),
            gen_server:reply(From, {ok, Snapshot}),
            Acc1
    end, State1, lists:reverse(Pending)).

-spec replace_building(map(), [map()]) -> [map()].
replace_building(Building = #{building_id := BuildingId}, Buildings) ->
    [case maps:get(building_id, Existing) =:= BuildingId of
        true -> Building;
        false -> Existing
    end || Existing <- Buildings].

-spec reply_pending_error(map(), map()) -> map().
reply_pending_error(Error, State = #{pending_requests := Pending}) ->
    lists:foreach(fun({_Request, From}) -> gen_server:reply(From, {error, Error}) end,
        Pending),
    State#{pending_requests := [], pending_request_count := 0}.

-spec clear_io_task(map()) -> map().
clear_io_task(State) ->
    clear_monitor(io_monitor(State)),
    State#{io_task := undefined}.

-spec io_monitor(map()) -> undefined | reference().
io_monitor(#{io_task := #{monitor := Monitor}}) -> Monitor;
io_monitor(_State) -> undefined.

-spec lease_deadline_valid(map()) -> boolean().
lease_deadline_valid(#{lease_deadline_ms := Deadline}) ->
    erlang:monotonic_time(millisecond) < Deadline.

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
