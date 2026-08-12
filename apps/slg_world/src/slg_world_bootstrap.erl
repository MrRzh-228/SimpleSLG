-module(slg_world_bootstrap).
-behaviour(gen_server).

%% @doc 地图初始化协调器只维护状态和重试节奏，所有存储工作交给受监督 worker。

-export([start_link/0, status/0]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2,
    handle_info/2, terminate/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec status() -> map().
status() -> gen_server:call(?MODULE, status, 1000).

-spec init([]) -> {ok, map(), {continue, start}}.
init([]) -> {ok, #{status => bootstrapping, attempt => 0, attempt_ref => undefined,
    attempt_pid => undefined, attempt_monitor => undefined, retry_timer => undefined},
    {continue, start}}.

-spec handle_continue(start, map()) -> {noreply, map()}.
handle_continue(start, State) -> {noreply, start_attempt(State)}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call(status, _From, State) ->
    {reply, maps:with([status, attempt, last_error], State), State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info({world_bootstrap_result, AttemptRef, ok},
        State = #{attempt_ref := AttemptRef}) ->
    State1 = finish_attempt(State),
    Count = slg_world_partition_sup:partition_count(),
    logger:notice(#{event => world_bootstrap_complete, partition_count => Count}),
    {noreply, maps:without([last_error], State1#{status := ready})};
handle_info({world_bootstrap_result, AttemptRef, {error, Reason}},
        State = #{attempt_ref := AttemptRef}) ->
    %% 日志只记录稳定分类，底层连接信息不越过 storage adapter 泄露。
    logger:error(#{event => world_bootstrap_failed,
        reason => safe_reason(Reason), attempt => maps:get(attempt, State)}),
    {noreply, schedule_retry(finish_attempt(State), safe_reason(Reason))};
handle_info({'DOWN', MonitorRef, process, Pid, Reason},
        State = #{attempt_monitor := MonitorRef, attempt_pid := Pid}) ->
    %% result 与 DOWN 都绑定当前 attempt。正常 worker 先发送 result；若在 init_ack 后
    %% 被 kill 或异常退出而没有结果，monitor 将 attempt 转入有界 retry。陈旧 DOWN
    %% 因 ref/pid 不匹配被忽略，不会覆盖新 attempt 或 ready 状态。
    logger:error(#{event => world_bootstrap_worker_exited,
        reason => safe_reason(Reason), attempt => maps:get(attempt, State)}),
    {noreply, schedule_retry(finish_attempt(State), bootstrap_worker_exited)};
handle_info(retry, State = #{status := retrying}) ->
    {noreply, start_attempt(State#{retry_timer := undefined})};
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, State) ->
    cancel_retry_timer(maps:get(retry_timer, State, undefined)),
    case maps:get(attempt_ref, State, undefined) of
        AttemptRef when is_reference(AttemptRef) ->
            ok = slg_world_bootstrap_sup:terminate_worker(AttemptRef);
        _ -> ok
    end,
    ok.

-spec start_attempt(map()) -> map().
start_attempt(State) ->
    cancel_retry_timer(maps:get(retry_timer, State, undefined)),
    AttemptRef = make_ref(),
    Attempt = maps:get(attempt, State) + 1,
    World = slg_world_config:world(),
    Mode = slg_world_config:bootstrap_mode(),
    case slg_world_bootstrap_sup:start_worker(self(), AttemptRef, Mode, World) of
        {ok, Pid} ->
            MonitorRef = erlang:monitor(process, Pid),
            State#{status := bootstrapping, attempt := Attempt,
                attempt_ref := AttemptRef, attempt_pid := Pid,
                attempt_monitor := MonitorRef, retry_timer := undefined};
        {error, Reason} ->
            schedule_retry(State#{attempt := Attempt, attempt_ref := AttemptRef,
                attempt_pid := undefined, attempt_monitor := undefined,
                retry_timer := undefined}, safe_reason(Reason))
    end.

-spec finish_attempt(map()) -> map().
finish_attempt(State) ->
    case maps:get(attempt_monitor, State, undefined) of
        MonitorRef when is_reference(MonitorRef) ->
            _ = erlang:demonitor(MonitorRef, [flush]);
        _ -> ok
    end,
    State#{attempt_pid := undefined, attempt_monitor := undefined}.

-spec schedule_retry(map(), atom()) -> map().
schedule_retry(State, Error) ->
    cancel_retry_timer(maps:get(retry_timer, State, undefined)),
    %% slg_world_config 把 retry delay 约束在 100..60000ms，失败不会忙循环，
    %% 每个 attempt 也只保留一个 timer，避免 result/DOWN 竞态叠加重试。
    Timer = erlang:send_after(slg_world_config:bootstrap_retry_ms(), self(), retry),
    State#{status := retrying, retry_timer := Timer, last_error => Error}.

-spec cancel_retry_timer(undefined | reference()) -> ok.
cancel_retry_timer(undefined) -> ok;
cancel_retry_timer(Timer) ->
    _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
    ok.

-spec safe_reason(term()) -> atom().
safe_reason(world_config_drift) -> world_config_drift;
safe_reason(tile_count_drift) -> tile_count_drift;
safe_reason({_PartitionId, projection_drift}) -> projection_drift;
safe_reason(#{class := Class}) when is_atom(Class) -> Class;
safe_reason({partition_start_failed, _PartitionId, _Reason}) -> partition_start_failed;
safe_reason(_Reason) -> bootstrap_failed.
