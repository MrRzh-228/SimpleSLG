-module(slg_world_lease_io_worker).
-behaviour(gen_server).

%% @doc 单次 MySQL lease 操作的受监督短任务。coordinator 退出时 worker 在进入 I/O 前
%% 自行终止；已进入事务的结果仍由 MySQL owner/epoch fencing 收敛。

-export([start_link/3]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2]).

-type operation() ::
    {acquire, slg_world_map:partition_id(), binary(), pos_integer()} |
    {renew, slg_world_map:partition_id(), binary(), pos_integer(), pos_integer()}.

-spec start_link(pid(), reference(), operation()) -> gen_server:start_ret().
start_link(Coordinator, Ref, Operation) ->
    gen_server:start_link(?MODULE, {Coordinator, Ref, Operation}, []).

-spec init({pid(), reference(), operation()}) -> {ok, map(), {continue, execute}}.
init({Coordinator, Ref, Operation}) ->
    Monitor = erlang:monitor(process, Coordinator),
    {ok, #{coordinator => Coordinator, monitor => Monitor, ref => Ref,
        operation => Operation}, {continue, execute}}.

-spec handle_continue(execute, map()) -> {stop, normal, map()}.
handle_continue(execute, State = #{coordinator := Coordinator, monitor := Monitor,
        ref := Ref, operation := Operation}) ->
    receive
        {'DOWN', Monitor, process, Coordinator, _Reason} -> {stop, normal, State}
    after 0 ->
        Result = execute(Operation),
        Coordinator ! {slg_world_lease_io_result, Ref, Result},
        {stop, normal, State}
    end.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, {error, unsupported}, map()}.
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.
-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.
-spec handle_info(term(), map()) -> {noreply, map()} | {stop, normal, map()}.
handle_info({'DOWN', Monitor, process, Coordinator, _Reason},
        State = #{monitor := Monitor, coordinator := Coordinator}) -> {stop, normal, State};
handle_info(_Info, State) -> {noreply, State}.

-spec execute(operation()) -> {ok, map()} | {error, map()}.
execute({acquire, PartitionId, OwnerId, Duration}) ->
    Store = store_module(),
    Store:acquire_partition_lease(PartitionId, OwnerId, Duration);
execute({renew, PartitionId, OwnerId, Epoch, Duration}) ->
    Store = store_module(),
    Store:renew_partition_lease(PartitionId, OwnerId, Epoch, Duration).

%% 测试 seam 仍经过真实 temporary worker/supervisor 生命周期，只替换最底层 store facade。
-spec store_module() -> module().
store_module() -> application:get_env(slg_world, lease_store_module, slg_store_api).
