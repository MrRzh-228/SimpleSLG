-module(slg_player_io_worker).
-behaviour(gen_server).

%% @doc 单次玩家 MySQL 操作的临时受监督 worker。
%% init 必须立即返回，真正的阻塞 I/O 在独立进程的 continue 中执行，避免阻塞 owner callback。

-export([start_link/3]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2]).

-type operation() ::
    {settle_resources, pos_integer(), binary(), pos_integer(), non_neg_integer()} |
    {renew_lease, pos_integer(), binary(), pos_integer(), pos_integer()}.

-spec start_link(pid(), reference(), operation()) -> gen_server:start_ret().
start_link(OwnerPid, Ref, Operation) ->
    gen_server:start_link(?MODULE, {OwnerPid, Ref, Operation}, []).

-spec init({pid(), reference(), operation()}) ->
    {ok, map(), {continue, execute}}.
init({OwnerPid, Ref, Operation}) ->
    OwnerMonitor = erlang:monitor(process, OwnerPid),
    {ok, #{owner_pid => OwnerPid, owner_monitor => OwnerMonitor,
        ref => Ref, operation => Operation},
        {continue, execute}}.

-spec handle_continue(execute, map()) -> {stop, normal, map()}.
handle_continue(execute, State = #{owner_pid := OwnerPid, ref := Ref,
        owner_monitor := OwnerMonitor, operation := Operation}) ->
    %% owner 若在 task 真正进入数据库前已退出，则不再制造无接收者的副作用。
    %% 已经进入事务后的提交不确定性由进程级 owner incarnation 和 epoch fencing 收敛。
    receive
        {'DOWN', OwnerMonitor, process, OwnerPid, _Reason} -> {stop, normal, State}
    after 0 ->
        Result = execute(Operation),
        OwnerPid ! {slg_player_io_result, Ref, Result},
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

-spec execute(operation()) -> {ok, term()} | {error, map()}.
execute({settle_resources, PlayerId, OwnerId, Epoch, NowSeconds}) ->
    Module = slg_player_config:io_module(),
    Module:settle_resources(PlayerId, OwnerId, Epoch, NowSeconds);
execute({renew_lease, PlayerId, OwnerId, Epoch, DurationSeconds}) ->
    Module = slg_player_config:io_module(),
    Module:renew_lease(PlayerId, OwnerId, Epoch, DurationSeconds).
