-module(slg_gateway_scheduler_client).
-behaviour(gen_server).

%% @doc Gateway 到 scheduler ACK facade 的分布式适配器。
%% 候选只来自 slg_core 临时服务发现；所有 erpc 尝试共享一个 monotonic 总 deadline，
%% Gateway 因此不需要也不得声明对 slg_scheduler 的静态 application 依赖。

-export([start_link/0, ack_ws_deliveries/2, scheduler_nodes/0, health/0,
    probe_nodes/2, probe_nodes/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-ifdef(TEST).
-export([try_ack_nodes_for_test/5, health_for_test/3, reset_cache_for_eunit/0,
    select_probe_nodes_for_test/2]).
-endif.

-define(MAX_READINESS_CANDIDATES, 8).
-define(READY_CACHE_TTL_MS, 1000).
-define(NOT_READY_CACHE_TTL_MS, 250).
-define(HEALTH_CALL_GRACE_MS, 100).
-define(CLEANUP_BUDGET_MS, 25).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec ack_ws_deliveries(pos_integer(), [pos_integer()]) -> {ok, map()} | {error, map()}.
ack_ws_deliveries(PlayerId, DeliveryIds) ->
    Nodes = ordered_nodes({PlayerId, DeliveryIds}, scheduler_nodes()),
    Deadline = erlang:monotonic_time(millisecond) +
        slg_gateway_config:delivery_ack_timeout_ms(),
    try_ack_nodes(Nodes, PlayerId, DeliveryIds, Deadline, fun remote_ack/4).

-spec scheduler_nodes() -> [node()].
scheduler_nodes() -> slg_core_api:service_nodes(scheduler).

%% @doc 节点数是服务发现视图；scheduler_ready 只有在至少一个候选节点的
%% durable delivery worker 与 MySQL 路径都可用时才为 true。
-spec health() -> #{scheduler_nodes := non_neg_integer(), scheduler_ready := boolean()}.
health() ->
    Nodes = lists:usort(scheduler_nodes()),
    TimeoutMs = slg_gateway_config:scheduler_readiness_timeout_ms(),
    Default = health_result(length(Nodes), false),
    try gen_server:call(?MODULE, {health, Nodes, TimeoutMs, fun readiness_probe/2},
            TimeoutMs + ?HEALTH_CALL_GRACE_MS) of
        Result when is_map(Result) -> Result;
        _ -> Default
    catch
        exit:_ -> Default
    end.

-spec init([]) -> {ok, map()}.
init([]) -> {ok, #{cache => undefined, rotation => 0}}.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, term(), map()}.
handle_call({health, Nodes0, TimeoutMs, ProbeFun}, _From, State)
        when is_list(Nodes0), is_integer(TimeoutMs), TimeoutMs >= 0,
            is_function(ProbeFun, 2) ->
    Nodes = lists:usort(Nodes0),
    Now = erlang:monotonic_time(millisecond),
    case cached_readiness(Nodes, Now, State) of
        {ok, Ready} -> {reply, health_result(length(Nodes), Ready), State};
        miss ->
            Rotation = maps:get(rotation, State, 0),
            {Selected, FailureRotation} = select_probe_nodes(Nodes, Rotation),
            Ready = probe_nodes(Selected, TimeoutMs, ProbeFun),
            CompletedAt = erlang:monotonic_time(millisecond),
            Ttl = case Ready of
                true -> ?READY_CACHE_TTL_MS;
                false -> ?NOT_READY_CACHE_TTL_MS
            end,
            %% 成功窗口是当前已知健康集合；只有整窗失败才继续轮转，避免
            %% 节点数大于上限时在健康窗与未知窗之间周期性抖动。
            NextRotation = case Ready of
                true -> Rotation;
                false -> FailureRotation
            end,
            Cache = #{nodes => Nodes, ready => Ready, expires_at => CompletedAt + Ttl},
            {reply, health_result(length(Nodes), Ready),
                State#{cache => Cache, rotation => NextRotation}}
    end;
handle_call(reset_cache, _From, State) ->
    {reply, ok, State#{cache => undefined, rotation => 0}};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info(_Info, State) -> {noreply, State}.

-spec health_result(non_neg_integer(), boolean()) -> map().
health_result(NodeCount, Ready) ->
    #{scheduler_nodes => NodeCount, scheduler_ready => Ready}.

-spec cached_readiness([node()], integer(), map()) -> {ok, boolean()} | miss.
cached_readiness(Nodes, Now, #{cache := #{nodes := Nodes, ready := Ready,
        expires_at := ExpiresAt}}) when Now < ExpiresAt -> {ok, Ready};
cached_readiness(_Nodes, _Now, _State) -> miss.

%% 候选窗口是编译期硬上限；失败缓存过期后 cursor 前进，使窗外节点也能被发现。
-spec select_probe_nodes([node()], non_neg_integer()) -> {[node()], non_neg_integer()}.
select_probe_nodes([], _Rotation) -> {[], 0};
select_probe_nodes(Nodes0, Rotation) ->
    Nodes = lists:usort(Nodes0),
    Count = length(Nodes),
    case Count =< ?MAX_READINESS_CANDIDATES of
        true -> {Nodes, 0};
        false ->
            Start = Rotation rem Count,
            Rotated = lists:nthtail(Start, Nodes) ++ lists:sublist(Nodes, Start),
            {lists:sublist(Rotated, ?MAX_READINESS_CANDIDATES),
                (Start + ?MAX_READINESS_CANDIDATES) rem Count}
    end.

-spec probe_nodes([node()], non_neg_integer()) -> boolean().
probe_nodes(Nodes, TimeoutMs) ->
    probe_nodes(Nodes, TimeoutMs, fun readiness_probe/2).

%% 每个候选并行探测但共享一次 monotonic 总 deadline；首个健康结果返回后，
%% 其余 worker 会被终止、demonitor，并清理本批次的迟到消息。
-spec probe_nodes([node()], non_neg_integer(), fun((node(), pos_integer()) -> boolean())) ->
    boolean().
probe_nodes([], _TimeoutMs, _ProbeFun) -> false;
probe_nodes(Nodes, TimeoutMs, ProbeFun) when is_function(ProbeFun, 2) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    BatchRef = make_ref(),
    Owner = self(),
    BoundedNodes = lists:sublist(lists:usort(Nodes), ?MAX_READINESS_CANDIDATES),
    Probes = lists:foldl(fun(Node, Acc) ->
        Remaining = max(1, Deadline - erlang:monotonic_time(millisecond)),
        {Pid, MonitorRef} = spawn_monitor(fun() ->
            Ready = try ProbeFun(Node, Remaining) of
                true -> true;
                _ -> false
            catch
                _:_ -> false
            end,
            Owner ! {scheduler_readiness_probe, BatchRef, self(), Ready}
        end),
        Acc#{Pid => MonitorRef}
    end, #{}, BoundedNodes),
    collect_readiness(BatchRef, Probes, Deadline).

-spec try_ack_nodes([node()], pos_integer(), [pos_integer()], integer(),
    fun((node(), pos_integer(), [pos_integer()], pos_integer()) -> term())) ->
    {ok, map()} | {error, map()}.
try_ack_nodes([], _PlayerId, _DeliveryIds, _Deadline, _Call) -> unavailable();
try_ack_nodes([Node | Rest], PlayerId, DeliveryIds, Deadline, Call) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining > 0 of
        false -> unavailable();
        true ->
            try Call(Node, PlayerId, DeliveryIds, Remaining) of
                {ok, Result = #{acked := _, already_acked := _}} -> {ok, Result};
                {error, #{retryable := true}} when Rest =/= [] ->
                    try_ack_nodes(Rest, PlayerId, DeliveryIds, Deadline, Call);
                {error, Error = #{class := _, code := _, retryable := _}} -> {error, Error};
                _ when Rest =/= [] ->
                    try_ack_nodes(Rest, PlayerId, DeliveryIds, Deadline, Call);
                _ -> unavailable()
            catch
                _:_ when Rest =/= [] ->
                    try_ack_nodes(Rest, PlayerId, DeliveryIds, Deadline, Call);
                _:_ -> unavailable()
            end
    end.

-spec remote_ack(node(), pos_integer(), [pos_integer()], pos_integer()) -> term().
remote_ack(Node, PlayerId, DeliveryIds, Timeout) ->
    erpc:call(Node, slg_scheduler_api, ack_ws_deliveries, [PlayerId, DeliveryIds], Timeout).

-spec readiness_probe(node(), pos_integer()) -> boolean().
readiness_probe(Node, Timeout) ->
    try erpc:call(Node, slg_scheduler_api, readiness, [Timeout], Timeout) of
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
        false -> cleanup_probes(BatchRef, Probes), false;
        true ->
            receive
                {scheduler_readiness_probe, BatchRef, Pid, true} ->
                    RemainingProbes = complete_probe(Pid, Probes),
                    cleanup_probes(BatchRef, RemainingProbes),
                    true;
                {scheduler_readiness_probe, BatchRef, Pid, false} ->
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
    CleanupDeadline = erlang:monotonic_time(millisecond) + ?CLEANUP_BUDGET_MS,
    Remaining = await_probe_downs(BatchRef, Probes, CleanupDeadline),
    maps:foreach(fun(_Pid, MonitorRef) ->
        _ = erlang:demonitor(MonitorRef, [flush])
    end, Remaining),
    flush_probe_batch(BatchRef).

-spec await_probe_downs(reference(), #{pid() => reference()}, integer()) ->
    #{pid() => reference()}.
await_probe_downs(_BatchRef, Probes, _Deadline) when map_size(Probes) =:= 0 -> Probes;
await_probe_downs(BatchRef, Probes, Deadline) ->
    RemainingMs = Deadline - erlang:monotonic_time(millisecond),
    case RemainingMs > 0 of
        false -> Probes;
        true ->
            receive
                {scheduler_readiness_probe, BatchRef, _Pid, _Ready} ->
                    await_probe_downs(BatchRef, Probes, Deadline);
                {'DOWN', MonitorRef, process, Pid, _Reason} ->
                    await_probe_downs(BatchRef,
                        remove_down_probe(Pid, MonitorRef, Probes), Deadline)
            after RemainingMs -> Probes
            end
    end.

-spec flush_probe_batch(reference()) -> ok.
flush_probe_batch(BatchRef) ->
    receive
        {scheduler_readiness_probe, BatchRef, _Pid, _Ready} -> flush_probe_batch(BatchRef)
    after 0 -> ok
    end.

-spec ordered_nodes(term(), [node()]) -> [node()].
ordered_nodes(Key, Nodes) ->
    [Node || {_Score, Node} <- lists:reverse(lists:sort(
        [{erlang:phash2({Key, Node}, 16#100000000), Node}
            || Node <- lists:usort(Nodes)]))].

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => retryable, code => scheduler_service_unavailable,
    retryable => true}}.

-ifdef(TEST).
try_ack_nodes_for_test(Nodes, PlayerId, DeliveryIds, BudgetMs, Call) ->
    try_ack_nodes(Nodes, PlayerId, DeliveryIds,
        erlang:monotonic_time(millisecond) + BudgetMs, Call).

health_for_test(Nodes, TimeoutMs, ProbeFun) ->
    gen_server:call(?MODULE, {health, Nodes, TimeoutMs, ProbeFun}, TimeoutMs + 500).

reset_cache_for_eunit() -> gen_server:call(?MODULE, reset_cache).

select_probe_nodes_for_test(Nodes, Rotation) -> select_probe_nodes(Nodes, Rotation).
-endif.
