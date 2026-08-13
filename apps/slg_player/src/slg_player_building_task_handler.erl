-module(slg_player_building_task_handler).
-behaviour(gen_server).

%% @doc 建筑完成 task 的短生命周期执行器。它只接收 scheduler 投递并启动受监督 I/O child，
%% 永不在 gen_server callback 中等待 MySQL；in-flight 上限让故障期 mailbox 不演化为无界并发。
-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(MAX_IN_FLIGHT, 32).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec init([]) -> {ok, map()}.
init([]) ->
    %% pg 成员资格是瞬态投递提示；进程重启后重新订阅，MySQL running claim 到期会恢复漏投任务。
    ok = slg_core_task_bus:subscribe(<<"city.building.complete.v1">>, self()),
    {ok, #{in_flight => #{}}}.

handle_call({slg_task_delivery, Task}, _From, State = #{in_flight := InFlight})
        when map_size(InFlight) < ?MAX_IN_FLIGHT ->
    case completion_operation(Task) of
        {ok, Operation} ->
            case start_completion_worker(Operation, State) of
                {noreply, State1} when State1 =/= State -> {reply, accepted, State1};
                {noreply, State} -> {reply, {retry, worker_unavailable}, State}
            end;
        {error, Reason} -> {reply, {retry, Reason}, State}
    end;
handle_call({slg_task_delivery, _Task}, _From, State) ->
    {reply, {retry, backpressure}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.
handle_cast(_Request, State) -> {noreply, State}.

handle_info({slg_player_io_result, Ref, {ok, Completion}}, State = #{in_flight := InFlight}) ->
    case maps:take(Ref, InFlight) of
        {#{player_id := PlayerId}, Remaining} ->
            ok = slg_player_api:building_completed(PlayerId, Completion),
            {noreply, State#{in_flight := Remaining}};
        error -> {noreply, State}
    end;
handle_info({slg_player_io_result, Ref, _Result}, State = #{in_flight := InFlight}) ->
    {noreply, State#{in_flight := maps:remove(Ref, InFlight)}};
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State = #{in_flight := InFlight}) ->
    {noreply, State#{in_flight := remove_monitor(Monitor, InFlight)}};
handle_info(_Info, State) -> {noreply, State}.

terminate(_Reason, _State) ->
    _ = slg_core_task_bus:unsubscribe(<<"city.building.complete.v1">>, self()),
    ok.

-spec completion_operation(map()) -> {ok, tuple()} | {error, unsupported_task}.
completion_operation(#{task_id := TaskId, task_type := <<"city.building.complete.v1">>,
        scheduler_owner_id := OwnerId, payload := #{<<"player_id">> := PlayerId,
            <<"building_id">> := BuildingId, <<"target_level">> := TargetLevel}})
        when is_binary(TaskId), is_binary(OwnerId), is_integer(PlayerId), is_integer(BuildingId),
                is_integer(TargetLevel) ->
    {ok, {complete_building_upgrade, TaskId, OwnerId, PlayerId, BuildingId, TargetLevel}};
completion_operation(_Task) -> {error, unsupported_task}.

-spec start_completion_worker(tuple(), map()) -> {noreply, map()}.
start_completion_worker(Operation, State = #{in_flight := InFlight}) ->
    Ref = make_ref(),
    case slg_player_io_sup:start_task(self(), Ref, Operation) of
        {ok, Pid} ->
            Monitor = erlang:monitor(process, Pid),
            {complete_building_upgrade, _TaskId, _OwnerId, PlayerId, _BuildingId, _TargetLevel} =
                Operation,
            {noreply, State#{in_flight := InFlight#{Ref => #{monitor => Monitor,
                player_id => PlayerId}}}};
        {error, Reason} ->
            logger:warning(#{event => player_building_task_worker_unavailable, reason => Reason}),
            {noreply, State}
    end.

-spec remove_monitor(reference(), map()) -> map().
remove_monitor(Monitor, InFlight) ->
    maps:filter(fun(_Ref, #{monitor := StoredMonitor}) -> StoredMonitor =/= Monitor end, InFlight).
