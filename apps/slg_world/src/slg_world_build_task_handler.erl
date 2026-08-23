-module(slg_world_build_task_handler).
-behaviour(gen_server).

%% @doc world fort completion 的投递 owner。按 task_type 专属订阅，避免不同领域 handler
%% 随机消费后丢弃任务；只做本地 owner 快照与有界 worker admission，不在 callback 等待 MySQL。
-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(MAX_IN_FLIGHT, 32).
-define(TASK_TYPE, <<"world.fort.complete.v1">>).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    %% core pg 在 release 正常启动顺序中已就绪；单应用恢复/测试若暂不可用则有限重试。
    %% 未订阅期间 task 保持 MySQL claim/pending，不能因为瞬态总线不可用而伪装成已处理。
    self() ! subscribe,
    {ok, #{in_flight => #{}, subscribed => false, subscribe_timer => undefined}}.

handle_call({slg_task_delivery, Task = #{task_type := ?TASK_TYPE}}, _From,
        State = #{in_flight := InFlight}) when map_size(InFlight) < ?MAX_IN_FLIGHT ->
    case operation(Task) of
        {ok, Operation} ->
            case start_worker(Operation, State) of
                {noreply, State1} when State1 =/= State -> {reply, accepted, State1};
                {noreply, State} -> {reply, {retry, worker_unavailable}, State}
            end;
        {error, Reason} -> {reply, {retry, Reason}, State}
    end;
handle_call({slg_task_delivery, #{task_type := ?TASK_TYPE}}, _From, State) ->
    {reply, {retry, backpressure}, State};
handle_call({slg_task_delivery, _Task}, _From, State) ->
    {reply, {retry, invalid_task}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.
handle_cast(_Request, State) -> {noreply, State}.

handle_info(subscribe, State) ->
    case slg_core_task_bus:subscribe(?TASK_TYPE, self()) of
        ok -> {noreply, State#{subscribed := true, subscribe_timer := undefined}};
        {error, _} ->
            Timer = erlang:send_after(1000, self(), subscribe),
            {noreply, State#{subscribed := false, subscribe_timer := Timer}}
    end;

handle_info({slg_world_command_result, Ref, _Result}, State = #{in_flight := InFlight}) ->
    case maps:take(Ref, InFlight) of
        {#{monitor := Monitor}, Rest} ->
            _ = erlang:demonitor(Monitor, [flush]),
            {noreply, State#{in_flight := Rest}};
        error -> {noreply, State}
    end;
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State = #{in_flight := InFlight}) ->
    {noreply, State#{in_flight := maps:filter(fun(_Ref, #{monitor := Stored}) ->
        Stored =/= Monitor end, InFlight)}};
handle_info(_Info, State) -> {noreply, State}.

terminate(_Reason, State) ->
    case maps:get(subscribe_timer, State, undefined) of
        undefined -> ok;
        Timer -> _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]), ok
    end,
    _ = case maps:get(subscribed, State, false) of
        true -> _ = slg_core_task_bus:unsubscribe(?TASK_TYPE, self());
        false -> ok
    end,
    ok.

-spec operation(map()) -> {ok, tuple()} | {error, atom()}.
operation(#{task_id := TaskId, scheduler_owner_id := SchedulerOwnerId,
        payload := #{<<"building_id">> := BuildingId, <<"world_id">> := WorldId,
            <<"partition_x">> := PX, <<"partition_y">> := PY}}) ->
    PartitionId = {WorldId, PX, PY},
    case slg_world_api:partition_ownership(PartitionId) of
        {ok, #{ownership := write_owner, owner_id := OwnerId, epoch := Epoch}} ->
            {ok, {complete_fort, TaskId, SchedulerOwnerId, OwnerId, Epoch, BuildingId}};
        _ -> {error, not_owner}
    end;
operation(_Task) -> {error, invalid_task}.

-spec start_worker(tuple(), map()) -> {noreply, map()}.
start_worker(Operation, State = #{in_flight := InFlight}) ->
    Ref = make_ref(),
    case slg_world_command_io_sup:start_task(self(), Ref, Operation) of
        {ok, Pid} ->
            Monitor = erlang:monitor(process, Pid),
            {noreply, State#{in_flight := InFlight#{Ref => #{monitor => Monitor}}}};
        {error, Reason} ->
            logger:warning(#{event => world_build_task_worker_unavailable, reason => Reason}),
            {noreply, State}
    end.
