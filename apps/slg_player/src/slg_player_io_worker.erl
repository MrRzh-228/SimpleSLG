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
    {ok, #{owner_pid => OwnerPid, ref => Ref, operation => Operation},
        {continue, execute}}.

-spec handle_continue(execute, map()) -> {stop, normal, map()}.
handle_continue(execute, State = #{owner_pid := OwnerPid, ref := Ref,
        operation := Operation}) ->
    Result = execute(Operation),
    OwnerPid ! {slg_player_io_result, Ref, Result},
    {stop, normal, State}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, {error, unsupported}, map()}.
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info(_Info, State) -> {noreply, State}.

-spec execute(operation()) -> {ok, term()} | {error, map()}.
execute({settle_resources, PlayerId, OwnerId, Epoch, NowSeconds}) ->
    Module = slg_player_config:io_module(),
    Module:settle_resources(PlayerId, OwnerId, Epoch, NowSeconds);
execute({renew_lease, PlayerId, OwnerId, Epoch, DurationSeconds}) ->
    Module = slg_player_config:io_module(),
    Module:renew_lease(PlayerId, OwnerId, Epoch, DurationSeconds).
