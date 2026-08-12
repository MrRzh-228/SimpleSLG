-module(slg_world_partition_sup).
-behaviour(supervisor).

%% @doc 地图逻辑 Partition worker 的动态监督入口。
%% supervisor 只维护节点内生命周期；第 10 周的 MySQL lease/epoch 才是写 owner 权威。

-export([start_link/0, start_partition/2, partition_pid/1, partition_count/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_partition(slg_world_map:partition_id(), [map()]) -> ok | {error, term()}.
start_partition(PartitionId, Tiles) ->
    ChildSpec = #{id => {?MODULE, PartitionId},
        start => {slg_world_partition, start_link, [PartitionId, Tiles]},
        restart => permanent, shutdown => 5000, type => worker,
        modules => [slg_world_partition]},
    case supervisor:start_child(?MODULE, ChildSpec) of
        {ok, _Pid} -> ok;
        {error, {already_started, _Pid}} -> ok;
        {error, already_present} ->
            case supervisor:restart_child(?MODULE, {?MODULE, PartitionId}) of
                {ok, _Pid} -> ok;
                {ok, _Pid, _Info} -> ok;
                {error, running} -> ok;
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec partition_pid(slg_world_map:partition_id()) -> {ok, pid()} | {error, unavailable}.
partition_pid(PartitionId) ->
    ChildId = {?MODULE, PartitionId},
    case lists:keyfind(ChildId, 1, supervisor:which_children(?MODULE)) of
        {ChildId, Pid, worker, _Modules} when is_pid(Pid) -> {ok, Pid};
        _ -> {error, unavailable}
    end.

-spec partition_count() -> non_neg_integer().
partition_count() ->
    length([Pid || {_Id, Pid, worker, _Modules} <- supervisor:which_children(?MODULE),
        is_pid(Pid)]).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) -> {ok, {#{strategy => one_for_one, intensity => 10, period => 10}, []}}.
