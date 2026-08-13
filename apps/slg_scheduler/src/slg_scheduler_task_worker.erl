-module(slg_scheduler_task_worker).
-behaviour(gen_server).

%% @doc 到期 task 的调度 owner。
%% 本进程只串行化 tick、health 与单个人工 run_once；所有 MySQL/Redis I/O 交给
%% temporary supervised child。执行中拒绝额外 run_once，避免调用者和结果队列无界积压。

-export([start_link/0, run_once/0, health/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
    code_change/3]).

-type state() :: #{owner_id := binary(), timer := reference() | undefined,
    last_result := map(), io_task := undefined | map(), prefer_mysql := boolean()}.

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec run_once() -> {ok, map()} | {error, term()}.
run_once() -> safe_call(run_once, {error, scheduler_unavailable}).

-spec health() -> map().
health() ->
    case whereis(?MODULE) of
        Pid when is_pid(Pid) ->
            case safe_call(health, #{running => false}) of
                Result when is_map(Result) -> Result;
                _ -> #{running => false}
            end;
        undefined -> #{running => false}
    end.

-spec init([]) -> {ok, state()}.
init([]) ->
    OwnerId = instance_id(<<"task">>),
    Timer = erlang:send_after(slg_scheduler_config:poll_interval_ms(), self(), tick),
    {ok, #{owner_id => OwnerId, timer => Timer, last_result => #{}, io_task => undefined,
        prefer_mysql => true}}.

-spec handle_call(term(), gen_server:from(), state()) ->
    {reply, term(), state()} | {noreply, state()}.
handle_call(run_once, _From, #{io_task := IoTask} = State) when IoTask =/= undefined ->
    {reply, {error, busy}, State};
handle_call(run_once, From, State) ->
    case start_cycle(State, From) of
        {ok, State1} -> {noreply, State1};
        {error, Reason, State1} -> {reply, {error, Reason}, State1}
    end;
handle_call(health, _From, State) ->
    {reply, #{running => true, owner_id => maps:get(owner_id, State),
        cycle_in_progress => maps:get(io_task, State) =/= undefined,
        last_result => maps:get(last_result, State)}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), state()) -> {noreply, state()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), state()) -> {noreply, state()}.
handle_info(tick, State) ->
    State1 = case maps:get(io_task, State) of
        undefined ->
            case start_cycle(State, undefined) of
                {ok, Started} -> Started;
                {error, _Reason, Unchanged} -> Unchanged
            end;
        _Running -> State
    end,
    Timer = erlang:send_after(slg_scheduler_config:poll_interval_ms(), self(), tick),
    {noreply, State1#{timer => Timer}};
handle_info({slg_scheduler_io_result, Ref, Result},
        #{io_task := #{ref := Ref, from := From, monitor := Monitor,
            timeout_timer := TimeoutTimer}} = State) ->
    cancel_timer(TimeoutTimer),
    _ = erlang:demonitor(Monitor, [flush]),
    {Reply, NextPreferMysql, LastResult} = cycle_result(Result, maps:get(prefer_mysql, State)),
    reply_if_waiting(From, Reply),
    {noreply, State#{io_task => undefined, prefer_mysql => NextPreferMysql,
        last_result => LastResult}};
handle_info({'DOWN', Monitor, process, _Pid, Reason},
        #{io_task := #{monitor := Monitor, from := From,
            timeout_timer := TimeoutTimer}} = State) ->
    cancel_timer(TimeoutTimer),
    %% child 即使在回传前异常退出也必须释放 busy 状态，不能让人工 run_once 永久阻塞。
    logger:error(#{event => scheduler_task_io_down, reason => Reason}),
    reply_if_waiting(From, {error, scheduler_cycle_failed}),
    {noreply, State#{io_task => undefined, last_result => #{error => scheduler_cycle_failed}}};
handle_info({task_cycle_timeout, Ref},
        #{io_task := #{ref := Ref, pid := Pid, from := From, monitor := Monitor}} = State) ->
    %% cycle 的外层 watchdog 兜住 MySQL/Redis driver 或远端 admission 不返回的情形。
    %% 先释放 busy，再以 shutdown 终止 temporary child；迟到结果携带旧 Ref，会被安全忽略。
    _ = erlang:demonitor(Monitor, [flush]),
    exit(Pid, shutdown),
    reply_if_waiting(From, {error, scheduler_cycle_timeout}),
    {noreply, State#{io_task => undefined,
        last_result => #{error => scheduler_cycle_timeout}}};
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), state()) -> ok.
terminate(_Reason, #{timer := Timer}) ->
    cancel_timer(Timer),
    ok.

-spec code_change(term(), state(), term()) -> {ok, state()}.
code_change(_OldVsn, State, _Extra) -> {ok, State}.

-spec start_cycle(state(), gen_server:from() | undefined) ->
    {ok, state()} | {error, term(), state()}.
start_cycle(State = #{owner_id := OwnerId, prefer_mysql := PreferMysql}, From) ->
    Ref = make_ref(),
    IoSup = application:get_env(slg_scheduler, task_io_sup_module, slg_scheduler_io_sup),
    case IoSup:start_task(self(), Ref, {task_cycle, OwnerId, PreferMysql}) of
        {ok, Pid} ->
            Monitor = erlang:monitor(process, Pid),
            TimeoutTimer = erlang:send_after(slg_scheduler_config:task_cycle_timeout_ms(),
                self(), {task_cycle_timeout, Ref}),
            {ok, State#{io_task => #{ref => Ref, pid => Pid, from => From,
                monitor => Monitor, timeout_timer => TimeoutTimer}}};
        {error, Reason} ->
            logger:error(#{event => scheduler_task_io_start_failed, reason => Reason}),
            {error, scheduler_unavailable, State#{last_result => #{error => scheduler_unavailable}}}
    end.

-spec cycle_result(term(), boolean()) -> {{ok, map()} | {error, term()}, boolean(), map()}.
cycle_result({{ok, Summary}, NextPreferMysql}, _Fallback) -> {{ok, Summary}, NextPreferMysql, Summary};
cycle_result({{error, Reason}, NextPreferMysql}, _Fallback) ->
    {{error, Reason}, NextPreferMysql, #{error => Reason}};
cycle_result({error, Reason}, Fallback) -> {{error, Reason}, Fallback, #{error => Reason}};
cycle_result(_Other, Fallback) ->
    {{error, scheduler_cycle_failed}, Fallback, #{error => scheduler_cycle_failed}}.

-spec reply_if_waiting(gen_server:from() | undefined, term()) -> ok.
reply_if_waiting(undefined, _Reply) -> ok;
reply_if_waiting(From, Reply) -> gen_server:reply(From, Reply).

-spec safe_call(term(), term()) -> term().
safe_call(Request, Default) ->
    try gen_server:call(?MODULE, Request, 5000)
    catch
        exit:_ -> Default
    end.

-spec instance_id(binary()) -> binary().
instance_id(Prefix) ->
    iolist_to_binary([Prefix, $-, atom_to_list(node()), $-,
        integer_to_list(erlang:unique_integer([positive]))]).

-spec cancel_timer(reference() | undefined) -> ok.
cancel_timer(undefined) -> ok;
cancel_timer(Timer) -> _ = erlang:cancel_timer(Timer), ok.
