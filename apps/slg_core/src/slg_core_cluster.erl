-module(slg_core_cluster).
-behaviour(gen_server).

%% @doc 维护分布式 Erlang 的临时成员视图并周期性连接种子节点。
%% 该视图只用于通信发现，不承担玩家、地图 Partition 或其他业务状态的权威归属。

-export([start_link/0, members/0, parse_seed_nodes/1, select_probe_seeds/5]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(DEFAULT_RECONNECT_INTERVAL_MS, 5000).
-define(DEFAULT_PROBE_TIMEOUT_MS, 2000).
-define(DEFAULT_MAX_PROBE_WORKERS, 8).

-type probe() :: #{
    seed := node(),
    child_id := term(),
    monitor_ref := reference(),
    timeout_ref := reference()
}.

-type state() :: #{
    seeds := [node()],
    reconnect_interval_ms := pos_integer(),
    probe_timeout_ms := pos_integer(),
    max_probe_workers := pos_integer(),
    probes := #{pid() => probe()},
    reconnect_timer_ref => reference()
}.

-spec start_link() -> gen_server:start_ret().
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec members() -> [node()].
members() ->
    [node() | nodes()].

-spec parse_seed_nodes(false | string()) -> [node()].
parse_seed_nodes(false) ->
    [];
parse_seed_nodes(Value) when is_list(Value) ->
    Tokens = string:lexemes(Value, ","),
    Nodes = [list_to_atom(string:trim(Token)) || Token <- Tokens, valid_seed(Token)],
    lists:usort(Nodes).

-spec select_probe_seeds([node()], node(), [node()], [node()], non_neg_integer()) -> [node()].
select_probe_seeds(_Seeds, _Self, _Connected, _InFlight, 0) ->
    [];
select_probe_seeds(Seeds, Self, Connected, InFlight, Limit) ->
    Candidates = [
        Seed
     || Seed <- Seeds,
        Seed =/= Self,
        not lists:member(Seed, Connected),
        not lists:member(Seed, InFlight)
    ],
    lists:sublist(Candidates, Limit).

-spec init([]) -> {ok, state()}.
init([]) ->
    Interval = positive_env(
        cluster_reconnect_interval_ms,
        ?DEFAULT_RECONNECT_INTERVAL_MS
    ),
    ProbeTimeout = positive_env(cluster_probe_timeout_ms, ?DEFAULT_PROBE_TIMEOUT_MS),
    MaxWorkers = positive_env(cluster_max_probe_workers, ?DEFAULT_MAX_PROBE_WORKERS),
    Seeds = parse_seed_nodes(os:getenv("SLG_CLUSTER_SEEDS")),
    %% 用邮箱消息触发首轮连接，避免在 init/1 中执行任何可能阻塞的网络调用。
    self() ! reconnect,
    {ok, #{
        seeds => Seeds,
        reconnect_interval_ms => Interval,
        probe_timeout_ms => ProbeTimeout,
        max_probe_workers => MaxWorkers,
        probes => #{}
    }}.

-spec handle_call(term(), gen_server:from(), state()) ->
    {reply, {error, unsupported_call}, state()}.
handle_call(_Request, _From, State) ->
    {reply, {error, unsupported_call}, State}.

-spec handle_cast(term(), state()) -> {noreply, state()}.
handle_cast(_Request, State) ->
    {noreply, State}.

-spec handle_info(term(), state()) -> {noreply, state()}.
handle_info(reconnect, #{reconnect_interval_ms := Interval} = State) ->
    %% 每轮只填满剩余 worker 容量，防止故障节点造成无上限进程和 mailbox 增长。
    State1 = start_available_probes(State),
    TimerRef = erlang:send_after(Interval, self(), reconnect),
    {noreply, State1#{reconnect_timer_ref => TimerRef}};
handle_info({cluster_probe_result, Pid, Seed, Result}, State) ->
    case take_probe(Pid, State) of
        {ok, Probe, State1} ->
            cleanup_probe_tracking(Probe),
            log_probe_result(Seed, Result),
            {noreply, State1};
        not_found ->
            {noreply, State}
    end;
handle_info({probe_timeout, Pid}, State) ->
    case take_probe(Pid, State) of
        {ok, Probe, State1} ->
            %% 超时后同时清理 monitor/timer 和临时 child，迟到结果会因已移出状态而被忽略。
            cleanup_probe_tracking(Probe),
            ok = slg_core_cluster_probe_sup:terminate_probe(maps:get(child_id, Probe)),
            logger:warning(#{
                event => cluster_seed_probe_timeout,
                seed_node => maps:get(seed, Probe)
            }),
            {noreply, State1};
        not_found ->
            {noreply, State}
    end;
handle_info({'DOWN', MonitorRef, process, Pid, Reason}, State) ->
    case take_probe(Pid, State) of
        {ok, #{monitor_ref := MonitorRef} = Probe, State1} ->
            maybe_cancel_timer(maps:get(timeout_ref, Probe)),
            log_probe_exit(maps:get(seed, Probe), Reason),
            {noreply, State1};
        {ok, Probe, State1} ->
            cleanup_probe_tracking(Probe),
            {noreply, State1};
        not_found ->
            {noreply, State}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

-spec terminate(term(), state()) -> ok.
terminate(_Reason, State) ->
    maybe_cancel_timer(maps:get(reconnect_timer_ref, State, undefined)),
    maps:foreach(
        fun(_Pid, Probe) ->
            cleanup_probe_tracking(Probe),
            ok = slg_core_cluster_probe_sup:terminate_probe(maps:get(child_id, Probe))
        end,
        maps:get(probes, State)
    ),
    ok.

-spec positive_env(atom(), pos_integer()) -> pos_integer().
positive_env(Key, Default) ->
    case application:get_env(slg_core, Key, Default) of
        Value when is_integer(Value), Value > 0 -> Value;
        _Invalid -> Default
    end.

-spec valid_seed(string()) -> boolean().
valid_seed(Token) ->
    Trimmed = string:trim(Token),
    Trimmed =/= [] andalso length(Trimmed) =< 255 andalso string:find(Trimmed, "@") =/= nomatch.

-spec start_available_probes(state()) -> state().
start_available_probes(#{
    seeds := Seeds,
    max_probe_workers := MaxWorkers,
    probes := Probes
} = State) ->
    Capacity = MaxWorkers - map_size(Probes),
    InFlight = [maps:get(seed, Probe) || Probe <- maps:values(Probes)],
    ToProbe = select_probe_seeds(Seeds, node(), nodes(), InFlight, max(0, Capacity)),
    lists:foldl(fun start_probe/2, State, ToProbe).

-spec start_probe(node(), state()) -> state().
start_probe(Seed, #{probe_timeout_ms := Timeout, probes := Probes} = State) ->
    %% net_adm:ping/1 可能等待网络超时，因此交给受监督临时 worker，cluster callback 只做编排。
    case slg_core_cluster_probe_sup:start_probe(self(), Seed) of
        {ok, ChildId, Pid} ->
            MonitorRef = erlang:monitor(process, Pid),
            TimeoutRef = erlang:send_after(Timeout, self(), {probe_timeout, Pid}),
            Probe = #{
                seed => Seed,
                child_id => ChildId,
                monitor_ref => MonitorRef,
                timeout_ref => TimeoutRef
            },
            State#{probes => maps:put(Pid, Probe, Probes)};
        {error, Reason} ->
            logger:error(#{event => cluster_seed_probe_start_failed, seed_node => Seed, reason => Reason}),
            State
    end.

-spec take_probe(pid(), state()) -> {ok, probe(), state()} | not_found.
take_probe(Pid, #{probes := Probes} = State) ->
    case maps:take(Pid, Probes) of
        {Probe, Remaining} -> {ok, Probe, State#{probes => Remaining}};
        error -> not_found
    end.

-spec cleanup_probe_tracking(probe()) -> ok.
cleanup_probe_tracking(Probe) ->
    maybe_cancel_timer(maps:get(timeout_ref, Probe)),
    _ = erlang:demonitor(maps:get(monitor_ref, Probe), [flush]),
    ok.

-spec log_probe_result(node(), pong | pang) -> ok.
log_probe_result(_Seed, pong) ->
    ok;
log_probe_result(Seed, pang) ->
    logger:debug(#{event => cluster_seed_unreachable, seed_node => Seed}),
    ok.

-spec log_probe_exit(node(), term()) -> ok.
log_probe_exit(_Seed, normal) ->
    ok;
log_probe_exit(Seed, Reason) ->
    logger:warning(#{event => cluster_seed_probe_exited, seed_node => Seed, reason => Reason}),
    ok.

-spec maybe_cancel_timer(undefined | reference()) -> ok.
maybe_cancel_timer(undefined) ->
    ok;
maybe_cancel_timer(TimerRef) ->
    _ = erlang:cancel_timer(TimerRef),
    ok.
