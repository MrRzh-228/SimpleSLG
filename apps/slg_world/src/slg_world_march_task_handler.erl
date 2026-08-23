-module(slg_world_march_task_handler).
-behaviour(gen_server).

%% @doc 行军两阶段 task 的 admission owner。handler 只读取本地 lease 投影并启动有界
%% supervised worker；真正 claim/lease fence 始终在 repository 最后一条 MySQL DML。
-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(MAX_IN_FLIGHT, 32).
-define(ARRIVE, <<"world.march.arrive.v1">>).
-define(CONFIRM, <<"world.march.source_confirm.v1">>).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) -> self() ! subscribe,
    {ok, #{in_flight => #{}, subscriptions => [], subscribe_timer => undefined}}.

handle_call({slg_task_delivery, Task}, _From, State = #{in_flight := InFlight})
        when map_size(InFlight) < ?MAX_IN_FLIGHT ->
    case operation(Task) of
        {ok, Operation} ->
            case start_worker(Operation, State) of
                {ok, State1} -> {reply, accepted, State1};
                {error, State1} -> {reply, {retry, worker_unavailable}, State1}
            end;
        {error, Reason} -> {reply, {retry, Reason}, State}
    end;
handle_call({slg_task_delivery, _Task}, _From, State) ->
    {reply, {retry, backpressure}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.
handle_cast(_Request, State) -> {noreply, State}.

handle_info(subscribe, State) ->
    case subscribe_all([?ARRIVE, ?CONFIRM], []) of
        {ok, Types} -> {noreply, State#{subscriptions := Types, subscribe_timer := undefined}};
        {error, Types} ->
            unsubscribe_all(Types),
            Timer = erlang:send_after(1000, self(), subscribe),
            {noreply, State#{subscriptions := [], subscribe_timer := Timer}}
    end;
handle_info({slg_world_command_result, Ref, _Result}, State = #{in_flight := InFlight}) ->
    case maps:take(Ref, InFlight) of
        {#{monitor := Monitor}, Rest} -> _ = erlang:demonitor(Monitor, [flush]),
            {noreply, State#{in_flight := Rest}};
        error -> {noreply, State}
    end;
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State = #{in_flight := InFlight}) ->
    {noreply, State#{in_flight := maps:filter(fun(_Ref, #{monitor := Stored}) ->
        Stored =/= Monitor end, InFlight)}};
handle_info(_Info, State) -> {noreply, State}.

terminate(_Reason, State) ->
    _ = case maps:get(subscribe_timer, State, undefined) of
        undefined -> ok;
        Timer -> _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}])
    end,
    unsubscribe_all(maps:get(subscriptions, State, [])), ok.

-spec operation(map()) -> {ok, tuple()} | {error, atom()}.
operation(#{task_id := TaskId, scheduler_owner_id := SchedulerOwnerId,
        task_type := ?ARRIVE, payload := #{<<"march_id">> := MarchId,
            <<"world_id">> := WorldId, <<"target_partition_x">> := PX,
            <<"target_partition_y">> := PY}}) ->
    owner_operation({WorldId, PX, PY}, fun(OwnerId, Epoch) ->
        {arrive_march, TaskId, SchedulerOwnerId, OwnerId, Epoch, MarchId}
    end);
operation(#{task_id := TaskId, scheduler_owner_id := SchedulerOwnerId,
        task_type := ?CONFIRM, payload := #{<<"march_id">> := MarchId,
            <<"world_id">> := WorldId, <<"source_partition_x">> := PX,
            <<"source_partition_y">> := PY}}) ->
    owner_operation({WorldId, PX, PY}, fun(OwnerId, Epoch) ->
        {confirm_march_source, TaskId, SchedulerOwnerId, OwnerId, Epoch, MarchId}
    end);
operation(_Task) -> {error, invalid_task}.

-spec owner_operation(slg_world_map:partition_id(), fun((binary(), pos_integer()) -> tuple())) ->
    {ok, tuple()} | {error, not_owner}.
owner_operation(PartitionId, Fun) -> case slg_world_api:partition_ownership(PartitionId) of
    {ok, #{ownership := write_owner, owner_id := OwnerId, epoch := Epoch}} ->
        {ok, Fun(OwnerId, Epoch)};
    _ -> {error, not_owner}
end.

-spec start_worker(tuple(), map()) -> {ok, map()} | {error, map()}.
start_worker(Operation, State = #{in_flight := InFlight}) ->
    Ref = make_ref(),
    case slg_world_command_io_sup:start_task(self(), Ref, Operation) of
        {ok, Pid} -> Monitor = erlang:monitor(process, Pid),
            {ok, State#{in_flight := InFlight#{Ref => #{monitor => Monitor}}}};
        {error, _} -> {error, State}
    end.

-spec subscribe_all([binary()], [binary()]) -> {ok, [binary()]} | {error, [binary()]}.
subscribe_all([], Acc) -> {ok, Acc};
subscribe_all([Type | Rest], Acc) -> case slg_core_task_bus:subscribe(Type, self()) of
    ok -> subscribe_all(Rest, [Type | Acc]);
    {error, _} -> {error, Acc}
end.

-spec unsubscribe_all([binary()]) -> ok.
unsubscribe_all(Types) -> lists:foreach(fun(Type) ->
    _ = slg_core_task_bus:unsubscribe(Type, self()) end, Types), ok.
