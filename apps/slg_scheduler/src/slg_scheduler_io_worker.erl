-module(slg_scheduler_io_worker).
-behaviour(gen_server).

%% @doc 只执行一次 scheduler cycle 的临时受监督 worker。
%% I/O 在 continue 中运行，使父 gen_server 始终能响应 health；父进程死亡前不启动
%% 操作，死亡后 monitor 会清理 child。结果仅回传进程内 ref，绝不写入持久状态。

-export([start_link/3]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2]).

-type operation() :: {task_cycle, binary(), boolean()} | {outbox_cycle, binary()} |
    {ws_delivery_cycle, binary()}.

-spec start_link(pid(), reference(), operation()) -> gen_server:start_ret().
start_link(OwnerPid, Ref, Operation) ->
    gen_server:start_link(?MODULE, {OwnerPid, Ref, Operation}, []).

-spec init({pid(), reference(), operation()}) -> {ok, map(), {continue, execute}}.
init({OwnerPid, Ref, Operation}) ->
    OwnerMonitor = erlang:monitor(process, OwnerPid),
    {ok, #{owner_pid => OwnerPid, owner_monitor => OwnerMonitor, ref => Ref,
        operation => Operation}, {continue, execute}}.

-spec handle_continue(execute, map()) -> {stop, normal, map()}.
handle_continue(execute, State = #{owner_pid := OwnerPid, owner_monitor := OwnerMonitor,
        ref := Ref, operation := Operation}) ->
    receive
        {'DOWN', OwnerMonitor, process, OwnerPid, _Reason} -> {stop, normal, State}
    after 0 ->
        Result = execute(Operation),
        OwnerPid ! {slg_scheduler_io_result, Ref, Result},
        {stop, normal, State}
    end.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, {error, unsupported}, map()}.
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info({'DOWN', OwnerMonitor, process, OwnerPid, _Reason},
        State = #{owner_monitor := OwnerMonitor, owner_pid := OwnerPid}) ->
    {stop, normal, State};
handle_info(_Info, State) -> {noreply, State}.

-spec execute(operation()) -> term().
execute(Operation) ->
    try run(Operation)
    catch
        Class:Reason:Stacktrace ->
            logger:error(#{event => scheduler_io_cycle_failed, class => Class,
                reason => Reason, stacktrace => Stacktrace}),
            {error, scheduler_cycle_failed}
    end.

-spec run(operation()) -> term().
run({task_cycle, OwnerId, PreferMysql}) ->
    slg_scheduler_task_job:run(OwnerId, PreferMysql);
run({outbox_cycle, OwnerId}) -> slg_scheduler_outbox_job:run(OwnerId);
run({ws_delivery_cycle, OwnerId}) -> slg_scheduler_ws_delivery_job:run(OwnerId).
