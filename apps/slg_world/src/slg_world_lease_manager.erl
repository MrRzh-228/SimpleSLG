-module(slg_world_lease_manager).
-behaviour(gen_server).

%% @doc 本节点 Partition lease coordinator。MySQL 才是 owner 权威；本进程仅把结果投影到
%% Partition，并用单一有界队列避免 64 个进程同步启动形成连接池/driver mailbox 风暴。

-export([start_link/0, watch/1, status/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-type partition_id() :: slg_world_map:partition_id().

-spec start_link() -> gen_server:startlink_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% 调用者 PID 只用于节点内监督投影，不进入 facade 参数、MySQL、Redis 或跨节点消息。
-spec watch(partition_id()) -> ok.
watch(PartitionId) ->
    try gen_server:cast(?MODULE, {watch, PartitionId, self()})
    catch exit:_ -> ok
    end.

-spec status() -> map().
status() ->
    try gen_server:call(?MODULE, status, 1000)
    catch exit:_ -> #{status => unavailable, write_owner_count => 0, in_flight => 0,
        pending => 0}
    end.

-spec init([]) -> {ok, map()}.
init([]) ->
    Tick = schedule_tick(),
    {ok, #{owner_id => new_owner_id(), entries => #{}, queue => queue:new(),
        queued => #{}, in_flight => #{}, tick_timer => Tick}}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call(status, _From, State) ->
    Entries = maps:get(entries, State),
    Owners = length([ok || #{status := write_owner} <- maps:values(Entries)]),
    {reply, #{status => ready, owner_id => maps:get(owner_id, State),
        partition_count => map_size(Entries), write_owner_count => Owners,
        in_flight => map_size(maps:get(in_flight, State)),
        pending => queue:len(maps:get(queue, State))}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast({watch, PartitionId, Pid}, State) when is_pid(Pid) ->
    {noreply, pump(register_partition(PartitionId, Pid, State))};
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info(tick, State) ->
    State1 = State#{tick_timer := schedule_tick()},
    {noreply, pump(schedule_due(State1))};
handle_info({slg_world_lease_io_result, Ref, Result}, State) ->
    case take_job(Ref, State) of
        {ok, Job, State1} -> {noreply, pump(apply_result(Job, Result, State1))};
        error -> {noreply, State}
    end;
handle_info({'DOWN', Monitor, process, Pid, Reason}, State) ->
    case take_job_by_monitor(Monitor, Pid, State) of
        {ok, Job, State1} -> {noreply, pump(apply_failure(Job, Reason, State1))};
        error -> {noreply, remove_partition_by_monitor(Monitor, Pid, State)}
    end;
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, State) ->
    cancel_timer(maps:get(tick_timer, State, undefined)),
    maps:foreach(fun(Ref, #{monitor := Monitor}) ->
        _ = erlang:demonitor(Monitor, [flush]),
        ok = slg_world_lease_io_sup:terminate_task(Ref)
    end, maps:get(in_flight, State)),
    maps:foreach(fun(_PartitionId, Entry) ->
        _ = erlang:demonitor(maps:get(monitor, Entry), [flush])
    end, maps:get(entries, State)),
    ok.

-spec register_partition(partition_id(), pid(), map()) -> map().
register_partition(PartitionId, Pid, State = #{entries := Entries}) ->
    case maps:get(PartitionId, Entries, undefined) of
        #{pid := Pid} -> State;
        OldEntry ->
            maybe_demonitor_entry(OldEntry),
            Generation = make_ref(),
            Monitor = erlang:monitor(process, Pid),
            Now = now_ms(),
            Entry = #{pid => Pid, monitor => Monitor, generation => Generation,
                status => read_only, epoch => undefined, deadline_ms => 0,
                next_action_ms => Now},
            notify_read_only(PartitionId, Pid),
            enqueue(PartitionId, Generation, acquire,
                State#{entries := Entries#{PartitionId => Entry}})
    end.

-spec schedule_due(map()) -> map().
schedule_due(State = #{entries := Entries}) ->
    Now = now_ms(),
    {Entries1, State1} = maps:fold(fun(PartitionId, Entry0, {EntryAcc, AccState}) ->
        Entry = expire_if_needed(PartitionId, Entry0, Now),
        AccState1 = case maps:get(next_action_ms, Entry) =< Now of
            true -> enqueue(PartitionId, maps:get(generation, Entry),
                action_for(Entry), AccState);
            false -> AccState
        end,
        {EntryAcc#{PartitionId => Entry}, AccState1}
    end, {#{}, State}, Entries),
    State1#{entries := Entries1}.

-spec expire_if_needed(partition_id(), map(), integer()) -> map().
expire_if_needed(PartitionId, Entry = #{status := write_owner, deadline_ms := Deadline}, Now)
        when Deadline =< Now ->
    notify_read_only(PartitionId, maps:get(pid, Entry)),
    Entry#{status := read_only, epoch := undefined, deadline_ms := 0,
        next_action_ms := Now};
expire_if_needed(_PartitionId, Entry, _Now) -> Entry.

-spec action_for(map()) -> acquire | {renew, pos_integer()}.
action_for(#{status := write_owner, epoch := Epoch}) -> {renew, Epoch};
action_for(_Entry) -> acquire.

-spec enqueue(partition_id(), reference(), acquire | {renew, pos_integer()}, map()) -> map().
enqueue(PartitionId, Generation, Action, State = #{queued := Queued, queue := Queue}) ->
    case maps:is_key(PartitionId, Queued) orelse job_for_partition(PartitionId, State) of
        true -> State;
        false ->
            case queue:len(Queue) < slg_world_config:lease_max_pending() of
                true -> State#{queue := queue:in({PartitionId, Generation, Action}, Queue),
                    queued := Queued#{PartitionId => true}};
                false -> State
            end
    end.

-spec pump(map()) -> map().
pump(State = #{queue := Queue, queued := Queued, in_flight := InFlight}) ->
    case map_size(InFlight) >= slg_world_config:lease_max_in_flight() of
        true -> State;
        false ->
            case queue:out(Queue) of
                {empty, _} -> State;
                {{value, {PartitionId, Generation, Action}}, Rest} ->
                    State1 = State#{queue := Rest, queued := maps:remove(PartitionId, Queued)},
                    case current_entry(PartitionId, Generation, State1) of
                        {ok, Entry} -> pump(start_job(PartitionId, Generation, Action, Entry, State1));
                        error -> pump(State1)
                    end
            end
    end.

-spec start_job(partition_id(), reference(), acquire | {renew, pos_integer()}, map(), map()) -> map().
start_job(PartitionId, Generation, Action, _Entry, State) ->
    Ref = make_ref(),
    OwnerId = maps:get(owner_id, State),
    Duration = slg_world_config:lease_duration_seconds(),
    Operation = case Action of
        acquire -> {acquire, PartitionId, OwnerId, Duration};
        {renew, Epoch} -> {renew, PartitionId, OwnerId, Epoch, Duration}
    end,
    case slg_world_lease_io_sup:start_task(self(), Ref, Operation) of
        {ok, Pid} ->
            Monitor = erlang:monitor(process, Pid),
            Job = #{partition_id => PartitionId, generation => Generation, action => Action,
                pid => Pid, monitor => Monitor},
            State#{in_flight := (maps:get(in_flight, State))#{Ref => Job}};
        {error, Reason} -> apply_failure(#{partition_id => PartitionId,
            generation => Generation, action => Action}, Reason, State)
    end.

-spec apply_result(map(), term(), map()) -> map().
apply_result(#{partition_id := PartitionId, generation := Generation},
        {ok, Route0}, State) ->
    %% worker result 可能在 Redis timeout 后才到达；从 adapter 的 observed_at 再 age，
    %% 剩余时间耗尽时必须走失败路径，不能从迟到响应重新起算本地写权限。
    Route = slg_store_api:age_partition_route(Route0),
    apply_aged_result(PartitionId, Generation, Route, State);
apply_result(Job, _InvalidOrError, State) -> apply_failure(Job, lease_operation_failed, State).

-spec apply_aged_result(partition_id(), reference(), map(), map()) -> map().
apply_aged_result(PartitionId, Generation,
        #{owner_id := OwnerId, epoch := Epoch, remaining_seconds := Remaining}, State)
        when Remaining > 0 ->
    case OwnerId =:= maps:get(owner_id, State) andalso
            current_entry(PartitionId, Generation, State) =/= error of
        true ->
            {ok, Entry} = current_entry(PartitionId, Generation, State),
            Deadline = now_ms() + Remaining * 1000,
            maps:get(pid, Entry) ! {slg_world_lease_state, PartitionId,
                OwnerId, Epoch, Deadline},
            put_entry(PartitionId, Entry#{status := write_owner, epoch := Epoch,
                deadline_ms := Deadline,
                next_action_ms := now_ms() + slg_world_config:lease_renew_interval_ms()}, State);
        false -> State
    end;
apply_aged_result(PartitionId, Generation, _ExpiredOrInvalid, State) ->
    apply_failure(#{partition_id => PartitionId, generation => Generation},
        lease_result_expired, State).

-spec apply_failure(map(), term(), map()) -> map().
apply_failure(#{partition_id := PartitionId, generation := Generation}, _Reason, State) ->
    case current_entry(PartitionId, Generation, State) of
        {ok, Entry} ->
            notify_read_only(PartitionId, maps:get(pid, Entry)),
            put_entry(PartitionId, Entry#{status := read_only, epoch := undefined,
                deadline_ms := 0,
                next_action_ms := now_ms() + slg_world_config:lease_retry_ms()}, State);
        error -> State
    end.

-spec take_job(reference(), map()) -> {ok, map(), map()} | error.
take_job(Ref, State = #{in_flight := InFlight}) ->
    case maps:take(Ref, InFlight) of
        {Job = #{monitor := Monitor}, Rest} ->
            _ = erlang:demonitor(Monitor, [flush]),
            {ok, Job, State#{in_flight := Rest}};
        error -> error
    end.

-spec take_job_by_monitor(reference(), pid(), map()) -> {ok, map(), map()} | error.
take_job_by_monitor(Monitor, Pid, State = #{in_flight := InFlight}) ->
    case [{Ref, Job} || {Ref, Job = #{monitor := JobMonitor, pid := JobPid}}
            <- maps:to_list(InFlight), JobMonitor =:= Monitor, JobPid =:= Pid] of
        [{Ref, Job}] -> {ok, Job, State#{in_flight := maps:remove(Ref, InFlight)}};
        [] -> error
    end.

-spec remove_partition_by_monitor(reference(), pid(), map()) -> map().
remove_partition_by_monitor(Monitor, Pid, State = #{entries := Entries}) ->
    Matches = [PartitionId || {PartitionId, #{monitor := EntryMonitor, pid := EntryPid}}
        <- maps:to_list(Entries), EntryMonitor =:= Monitor, EntryPid =:= Pid],
    lists:foldl(fun(PartitionId, Acc) ->
        Acc#{entries := maps:remove(PartitionId, maps:get(entries, Acc)),
            queued := maps:remove(PartitionId, maps:get(queued, Acc))}
    end, State, Matches).

-spec current_entry(partition_id(), reference(), map()) -> {ok, map()} | error.
current_entry(PartitionId, Generation, State) ->
    case maps:get(PartitionId, maps:get(entries, State), undefined) of
        Entry = #{generation := Generation} -> {ok, Entry};
        _ -> error
    end.

-spec put_entry(partition_id(), map(), map()) -> map().
put_entry(PartitionId, Entry, State) ->
    State#{entries := (maps:get(entries, State))#{PartitionId => Entry}}.

-spec job_for_partition(partition_id(), map()) -> boolean().
job_for_partition(PartitionId, State) ->
    lists:any(fun(#{partition_id := Id}) -> Id =:= PartitionId end,
        maps:values(maps:get(in_flight, State))).

-spec notify_read_only(partition_id(), pid()) -> ok.
notify_read_only(PartitionId, Pid) ->
    Pid ! {slg_world_lease_state, PartitionId, read_only},
    ok.

-spec maybe_demonitor_entry(undefined | map()) -> ok.
maybe_demonitor_entry(undefined) -> ok;
maybe_demonitor_entry(Entry) -> _ = erlang:demonitor(maps:get(monitor, Entry), [flush]), ok.

-spec new_owner_id() -> binary().
new_owner_id() -> binary:encode_hex(crypto:hash(sha256,
    term_to_binary({node(), erlang:unique_integer([positive, monotonic]), make_ref()})), lowercase).

-spec now_ms() -> integer().
now_ms() -> slg_world_config:lease_now_ms().

-spec schedule_tick() -> reference().
schedule_tick() -> erlang:send_after(slg_world_config:lease_tick_ms(), self(), tick).

-spec cancel_timer(undefined | reference()) -> ok.
cancel_timer(undefined) -> ok;
cancel_timer(Timer) -> _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]), ok.
