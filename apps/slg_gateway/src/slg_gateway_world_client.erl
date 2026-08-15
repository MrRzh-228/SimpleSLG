-module(slg_gateway_world_client).

%% @doc Gateway 到世界 facade 的分布式适配器。
%% 当前按稳定 Partition 键排列 world 节点；第 10 周 not_owner 路由仍复用同一外部请求。

-export([get_map_view/4, start_world_build/2, start_march/2,
    get_world_building_status/2, get_march_status/2, get_task_status/2,
    health/0, world_nodes/0, route_node/2, probe_nodes/2,
    probe_nodes/3]).

-spec get_map_view(pos_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer()) ->
    {ok, map()} | {error, map()}.
get_map_view(WorldId, X, Y, Radius) ->
    PartitionWidth = slg_core_config:get([<<"world">>, <<"partition_width">>]),
    PartitionHeight = slg_core_config:get([<<"world">>, <<"partition_height">>]),
    Key = {WorldId, X div PartitionWidth, Y div PartitionHeight},
    Nodes = ordered_nodes(Key, world_nodes()),
    Timeout = max(1, slg_gateway_config:world_call_timeout_ms() div max(1, length(Nodes))),
    try_nodes(Nodes, [WorldId, X, Y, Radius], Timeout).

-spec start_world_build(pos_integer(), map()) -> {ok, map()} | {error, map()}.
start_world_build(PlayerId, Command = #{world_id := WorldId, x := X, y := Y}) ->
    PartitionWidth = slg_core_config:get([<<"world">>, <<"partition_width">>]),
    PartitionHeight = slg_core_config:get([<<"world">>, <<"partition_height">>]),
    Key = {WorldId, X div PartitionWidth, Y div PartitionHeight},
    Nodes = ordered_nodes(Key, world_nodes()),
    Timeout = max(1, slg_gateway_config:world_call_timeout_ms() div max(1, length(Nodes))),
    try_build_nodes(Nodes, PlayerId, Command, Timeout).

-spec start_march(pos_integer(), map()) -> {ok, map()} | {error, map()}.
start_march(PlayerId, Command = #{world_id := WorldId, start_x := X, start_y := Y}) ->
    PartitionWidth = slg_core_config:get([<<"world">>, <<"partition_width">>]),
    PartitionHeight = slg_core_config:get([<<"world">>, <<"partition_height">>]),
    Key = {WorldId, X div PartitionWidth, Y div PartitionHeight},
    Nodes = ordered_nodes(Key, world_nodes()),
    %% 所有候选共享一次 monotonic 总 deadline；节点数增加不会线性放大客户端等待。
    Deadline = erlang:monotonic_time(millisecond) +
        slg_gateway_config:world_call_timeout_ms(),
    try_march_nodes(Nodes, PlayerId, Command, Deadline).

-spec get_world_building_status(pos_integer(), pos_integer()) ->
    {ok, map()} | {error, map()}.
get_world_building_status(PlayerId, BuildingId) ->
    query_status(get_world_building_status, PlayerId, BuildingId).

-spec get_march_status(pos_integer(), pos_integer()) -> {ok, map()} | {error, map()}.
get_march_status(PlayerId, MarchId) ->
    query_status(get_march_status, PlayerId, MarchId).

-spec get_task_status(pos_integer(), binary()) -> {ok, map()} | {error, map()}.
get_task_status(PlayerId, TaskId) ->
    query_status(get_task_status, PlayerId, TaskId).

%% @doc 状态查询可由任意 world 节点从共享 MySQL 回答；节点候选共享同一 monotonic
%% deadline，单个故障节点不会把客户端总等待时间按节点数放大。
-spec query_status(atom(), pos_integer(), pos_integer() | binary()) ->
    {ok, map()} | {error, map()}.
query_status(Function, PlayerId, EntityId) ->
    Nodes = ordered_nodes({world_status, PlayerId, EntityId}, world_nodes()),
    Deadline = erlang:monotonic_time(millisecond) +
        slg_gateway_config:world_call_timeout_ms(),
    try_query_nodes(Nodes, Function, [PlayerId, EntityId], Deadline).

%% @doc readiness 只通过 slg_world_api 稳定 facade 探测。节点数是服务发现视图，
%% world_ready 则要求至少一个节点在严格总 deadline 内报告完成 bootstrap。
-spec health() -> #{world_nodes := non_neg_integer(), world_ready := boolean()}.
health() ->
    Nodes = world_nodes(),
    #{world_nodes => length(Nodes),
        world_ready => probe_nodes(Nodes, slg_gateway_config:world_readiness_timeout_ms())}.

-spec probe_nodes([node()], non_neg_integer()) -> boolean().
probe_nodes(Nodes, TimeoutMs) ->
    probe_nodes(Nodes, TimeoutMs, fun readiness_probe/2).

%% @doc ProbeFun 是确定性测试 seam；每个节点在同一短总 deadline 下并行探测。
%% worker 全部受 monitor 跟踪，首个 ready 或 deadline 后会终止并 drain 当前 batch，
%% 防止临时进程和迟到 result/DOWN 污染调用者 mailbox。
-spec probe_nodes([node()], non_neg_integer(), fun((node(), pos_integer()) -> boolean())) ->
    boolean().
probe_nodes([], _TimeoutMs, _ProbeFun) -> false;
probe_nodes(Nodes, TimeoutMs, ProbeFun) when is_function(ProbeFun, 2) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    BatchRef = make_ref(),
    Owner = self(),
    Probes = lists:foldl(fun(Node, Acc) ->
        Remaining = max(1, Deadline - erlang:monotonic_time(millisecond)),
        {Pid, MonitorRef} = spawn_monitor(fun() ->
            Ready = try ProbeFun(Node, Remaining) of
                true -> true;
                _ -> false
            catch
                _:_ -> false
            end,
            Owner ! {world_readiness_probe, BatchRef, self(), Ready}
        end),
        Acc#{Pid => MonitorRef}
    end, #{}, lists:usort(Nodes)),
    collect_readiness(BatchRef, Probes, Deadline).

-spec world_nodes() -> [node()].
world_nodes() -> slg_core_api:service_nodes(world).

-spec route_node(term(), [node()]) -> {ok, node()} | {error, unavailable}.
route_node(_Key, []) -> {error, unavailable};
route_node(Key, Nodes) ->
    {ok, element(2, lists:max([{erlang:phash2({Key, Node}, 16#100000000), Node}
        || Node <- lists:usort(Nodes)]))}.

-spec ordered_nodes(term(), [node()]) -> [node()].
ordered_nodes(Key, Nodes) ->
    [Node || {_Score, Node} <- lists:reverse(lists:sort(
        [{erlang:phash2({Key, Node}, 16#100000000), Node}
            || Node <- lists:usort(Nodes)]))].

-spec try_nodes([node()], [term()], pos_integer()) -> {ok, map()} | {error, map()}.
try_nodes([], _Args, _Timeout) -> unavailable();
try_nodes([Node | Rest], Args, Timeout) ->
    try erpc:call(Node, slg_world_api, get_map_view, Args, Timeout) of
        {ok, View} when is_map(View) -> {ok, View};
        {error, #{retryable := true}} when Rest =/= [] -> try_nodes(Rest, Args, Timeout);
        {error, Error = #{class := _, code := _, retryable := _}} -> {error, Error};
        _ -> try_nodes(Rest, Args, Timeout)
    catch
        _:_ -> try_nodes(Rest, Args, Timeout)
    end.

-spec try_build_nodes([node()], pos_integer(), map(), pos_integer()) ->
    {ok, map()} | {error, map()}.
try_build_nodes([], _PlayerId, _Command, _Timeout) -> unavailable();
try_build_nodes([Node | Rest], PlayerId, Command, Timeout) ->
    %% failover 保留原 command_id；commit 结果未知时下一节点/重试从 processed_commands 恢复。
    try erpc:call(Node, slg_world_api, start_world_build, [PlayerId, Command], Timeout) of
        {ok, Result} when is_map(Result) -> {ok, Result};
        {error, #{class := not_owner}} when Rest =/= [] ->
            try_build_nodes(Rest, PlayerId, Command, Timeout);
        {error, #{retryable := true}} when Rest =/= [] ->
            try_build_nodes(Rest, PlayerId, Command, Timeout);
        {error, Error = #{class := _, code := _, retryable := _}} -> {error, Error};
        _ -> try_build_nodes(Rest, PlayerId, Command, Timeout)
    catch _:_ -> try_build_nodes(Rest, PlayerId, Command, Timeout)
    end.

-spec try_march_nodes([node()], pos_integer(), map(), integer()) ->
    {ok, map()} | {error, map()}.
try_march_nodes([], _PlayerId, _Command, _Deadline) -> unavailable();
try_march_nodes([Node | Rest], PlayerId, Command, Deadline) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining > 0 of
        false -> unavailable();
        true ->
            try erpc:call(Node, slg_world_api, start_march, [PlayerId, Command], Remaining) of
                {ok, Result} when is_map(Result) -> {ok, Result};
                {error, #{class := not_owner}} when Rest =/= [] ->
                    try_march_nodes(Rest, PlayerId, Command, Deadline);
                {error, #{retryable := true}} when Rest =/= [] ->
                    try_march_nodes(Rest, PlayerId, Command, Deadline);
                {error, Error = #{class := _, code := _, retryable := _}} -> {error, Error};
                _ -> try_march_nodes(Rest, PlayerId, Command, Deadline)
            catch _:_ -> try_march_nodes(Rest, PlayerId, Command, Deadline)
            end
    end.

-spec try_query_nodes([node()], atom(), [term()], integer()) ->
    {ok, map()} | {error, map()}.
try_query_nodes([], _Function, _Args, _Deadline) -> unavailable();
try_query_nodes([Node | Rest], Function, Args, Deadline) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining > 0 of
        false -> unavailable();
        true ->
            try erpc:call(Node, slg_world_api, Function, Args, Remaining) of
                {ok, Result} when is_map(Result) -> {ok, Result};
                {error, #{retryable := true}} when Rest =/= [] ->
                    try_query_nodes(Rest, Function, Args, Deadline);
                {error, Error = #{class := _, code := _, retryable := _}} -> {error, Error};
                _ -> try_query_nodes(Rest, Function, Args, Deadline)
            catch _:_ -> try_query_nodes(Rest, Function, Args, Deadline)
            end
    end.

-spec readiness_probe(node(), pos_integer()) -> boolean().
readiness_probe(Node, Timeout) ->
    try erpc:call(Node, slg_world_api, health, [], Timeout) of
        #{ready := true} -> true;
        _ -> false
    catch
        _:_ -> false
    end.

-spec collect_readiness(reference(), #{pid() => reference()}, integer()) -> boolean().
collect_readiness(BatchRef, Probes, _Deadline) when map_size(Probes) =:= 0 ->
    flush_probe_batch(BatchRef),
    false;
collect_readiness(BatchRef, Probes, Deadline) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining > 0 of
        false ->
            cleanup_probes(BatchRef, Probes),
            false;
        true ->
            receive
                {world_readiness_probe, BatchRef, Pid, true} ->
                    RemainingProbes = complete_probe(Pid, Probes),
                    cleanup_probes(BatchRef, RemainingProbes),
                    true;
                {world_readiness_probe, BatchRef, Pid, false} ->
                    collect_readiness(BatchRef, complete_probe(Pid, Probes), Deadline);
                {'DOWN', MonitorRef, process, Pid, _Reason} ->
                    collect_readiness(BatchRef,
                        remove_down_probe(Pid, MonitorRef, Probes), Deadline)
            after Remaining ->
                cleanup_probes(BatchRef, Probes),
                false
            end
    end.

-spec complete_probe(pid(), #{pid() => reference()}) -> #{pid() => reference()}.
complete_probe(Pid, Probes) ->
    case maps:take(Pid, Probes) of
        {MonitorRef, Rest} ->
            _ = erlang:demonitor(MonitorRef, [flush]),
            Rest;
        error -> Probes
    end.

-spec remove_down_probe(pid(), reference(), #{pid() => reference()}) ->
    #{pid() => reference()}.
remove_down_probe(Pid, MonitorRef, Probes) ->
    case maps:find(Pid, Probes) of
        {ok, MonitorRef} -> maps:remove(Pid, Probes);
        _ -> Probes
    end.

-spec cleanup_probes(reference(), #{pid() => reference()}) -> ok.
cleanup_probes(BatchRef, Probes) ->
    maps:foreach(fun(Pid, _MonitorRef) -> exit(Pid, kill) end, Probes),
    maps:foreach(fun(Pid, MonitorRef) -> await_probe_down(Pid, MonitorRef) end, Probes),
    flush_probe_batch(BatchRef).

-spec await_probe_down(pid(), reference()) -> ok.
await_probe_down(Pid, MonitorRef) ->
    receive
        {'DOWN', MonitorRef, process, Pid, _Reason} -> ok
    after 100 ->
        _ = erlang:demonitor(MonitorRef, [flush]),
        ok
    end.

-spec flush_probe_batch(reference()) -> ok.
flush_probe_batch(BatchRef) ->
    receive
        {world_readiness_probe, BatchRef, _Pid, _Ready} -> flush_probe_batch(BatchRef)
    after 0 -> ok
    end.

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => retryable, code => world_service_unavailable,
    retryable => true}}.
