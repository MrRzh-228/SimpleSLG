-module(slg_world_partition).
-behaviour(gen_server).

%% @doc 单个逻辑 Partition 的节点内只读投影 owner。
%% 第 9 周不接受写命令；第 10 周取得 MySQL lease/epoch 后才会扩展写路径。

-export([start_link/2, view/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link(slg_world_map:partition_id(), [map()]) -> gen_server:start_ret().
start_link(PartitionId, Tiles) -> gen_server:start_link(?MODULE, [PartitionId, Tiles], []).

-spec view(pid(), slg_world_map:bounds()) -> {ok, [map()]}.
view(Pid, Bounds) -> gen_server:call(Pid, {view, Bounds}, 1000).

-spec init([term()]) -> {ok, map()}.
init([PartitionId, Tiles]) ->
    {ok, #{partition_id => PartitionId, tiles => Tiles}}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call({view, Bounds}, _From, State = #{tiles := Tiles}) ->
    %% 单次查询最多扫描一个 32×32 投影，计算有明确上限，不进入数据库或跨节点等待。
    {reply, {ok, slg_world_map:tiles_in_bounds(Tiles, Bounds)}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, _State) -> ok.
