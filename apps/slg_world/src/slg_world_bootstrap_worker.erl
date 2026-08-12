-module(slg_world_bootstrap_worker).

%% @doc 受监督的短生命周期地图装载任务。阻塞 MySQL I/O 只发生在此 worker，
%% 不占用 coordinator 或 Partition 的 gen_server callback。

-export([start_link/4, init/4]).

-spec start_link(pid(), reference(), persistent | generated, map()) ->
    {ok, pid()} | {error, term()}.
start_link(Coordinator, AttemptRef, Mode, World) ->
    proc_lib:start_link(?MODULE, init, [Coordinator, AttemptRef, Mode, World]).

-spec init(pid(), reference(), persistent | generated, map()) -> no_return().
init(Coordinator, AttemptRef, Mode, World) ->
    proc_lib:init_ack({ok, self()}),
    Result = try load(Mode, World) of
        {ok, Partitions} -> start_partitions(Partitions);
        {error, Reason} -> {error, Reason}
    catch
        Class:Reason -> {error, {Class, Reason}}
    end,
    Coordinator ! {world_bootstrap_result, AttemptRef, Result},
    exit(normal).

-spec load(persistent | generated, map()) ->
    {ok, [{slg_world_map:partition_id(), [map()]}]} | {error, term()}.
load(persistent, World) -> slg_world_repository:load_or_seed(World);
load(generated, World) ->
    {ok, [{PartitionId, slg_world_map:generate_partition(PartitionId, World)}
        || PartitionId <- slg_world_map:all_partition_ids(World)]}.

-spec start_partitions([{slg_world_map:partition_id(), [map()]}]) -> ok | {error, term()}.
start_partitions([]) -> ok;
start_partitions([{PartitionId, Tiles} | Rest]) ->
    case slg_world_partition_sup:start_partition(PartitionId, Tiles) of
        ok -> start_partitions(Rest);
        {error, Reason} -> {error, {partition_start_failed, PartitionId, Reason}}
    end.
