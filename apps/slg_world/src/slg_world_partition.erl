-module(slg_world_partition).
-behaviour(gen_server).

%% @doc 单个逻辑 Partition 的节点内投影。进程存在只代表可读；只有 coordinator 投影的
%% 有效 MySQL lease 才进入 write_owner，任何失租/失败通知都会 fail-closed 降为只读。

-export([start_link/2, view/2, ownership/1, authorize_write/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link(slg_world_map:partition_id(), [map()]) -> gen_server:start_ret().
start_link(PartitionId, Tiles) -> gen_server:start_link(?MODULE, [PartitionId, Tiles], []).

-spec view(pid(), slg_world_map:bounds()) -> {ok, [map()]}.
view(Pid, Bounds) -> gen_server:call(Pid, {view, Bounds}, 1000).

-spec ownership(pid()) -> map().
ownership(Pid) -> gen_server:call(Pid, ownership, 1000).

-spec authorize_write(pid(), binary(), pos_integer()) -> ok | {error, map()}.
authorize_write(Pid, OwnerId, Epoch) ->
    gen_server:call(Pid, {authorize_write, OwnerId, Epoch}, 1000).

-spec init([term()]) -> {ok, map()}.
init([PartitionId, Tiles]) ->
    ok = slg_world_lease_manager:watch(PartitionId),
    {ok, #{partition_id => PartitionId, tiles => Tiles, ownership => read_only,
        owner_id => undefined, epoch => undefined, lease_deadline_ms => 0}}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call({view, Bounds}, _From, State = #{tiles := Tiles}) ->
    %% 单次查询最多扫描一个 32×32 投影，计算有明确上限，不进入数据库或跨节点等待。
    {reply, {ok, slg_world_map:tiles_in_bounds(Tiles, Bounds)}, State};
handle_call(ownership, _From, State) ->
    {reply, maps:with([partition_id, ownership, owner_id, epoch, lease_deadline_ms], State), State};
handle_call({authorize_write, OwnerId, Epoch}, _From,
        State = #{ownership := write_owner, owner_id := OwnerId, epoch := Epoch,
            lease_deadline_ms := Deadline}) ->
    case erlang:monotonic_time(millisecond) < Deadline of
        true -> {reply, ok, State};
        false -> {reply, not_owner(partition_lease_expired), demote(State)}
    end;
handle_call({authorize_write, _OwnerId, _Epoch}, _From, State) ->
    {reply, not_owner(partition_fence_rejected), State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info({slg_world_lease_state, PartitionId, OwnerId, Epoch, Deadline},
        State = #{partition_id := PartitionId}) when is_binary(OwnerId),
        is_integer(Epoch), Epoch > 0, is_integer(Deadline) ->
    {noreply, State#{ownership := write_owner, owner_id := OwnerId,
        epoch := Epoch, lease_deadline_ms := Deadline}};
handle_info({slg_world_lease_state, PartitionId, read_only},
        State = #{partition_id := PartitionId}) -> {noreply, demote(State)};
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, _State) -> ok.

-spec demote(map()) -> map().
demote(State) -> State#{ownership := read_only, owner_id := undefined,
    epoch := undefined, lease_deadline_ms := 0}.

-spec not_owner(atom()) -> {error, map()}.
not_owner(Code) -> {error, #{class => not_owner, code => Code, retryable => true}}.
