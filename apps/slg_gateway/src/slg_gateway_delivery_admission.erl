-module(slg_gateway_delivery_admission).
-behaviour(gen_server).

%% @doc Gateway 节点内唯一的 WebSocket session registry 与 delivery credit owner。
%% MySQL delivery 才是持久 backlog；这里的 PID、monitor、incarnation 和 pending ID
%% 都可在进程/节点重启后丢弃，并由 scheduler 重放恢复。

-export([start_link/0, register_session/2, current_session/3, unregister_session/3,
    acknowledge/3, health/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec register_session(pos_integer(), pid()) -> {ok, binary()} | {error, term()}.
register_session(PlayerId, Pid) when is_integer(PlayerId), PlayerId > 0, is_pid(Pid) ->
    Lock = {{?MODULE, PlayerId}, self()},
    %% One cluster-lock attempt keeps concurrent top-login admission bounded;
    %% the client can retry instead of tying up a Cowboy process indefinitely.
    LockNodes = [node() | nodes()],
    case global:trans(Lock, fun() -> replace_session(PlayerId, Pid) end,
            LockNodes, 1) of
        aborted -> {error, session_registration_aborted};
        Result -> Result
    end;
register_session(_PlayerId, _Pid) -> {error, invalid_session}.

-spec current_session(pos_integer(), pid(), binary()) -> boolean().
current_session(PlayerId, Pid, Incarnation)
        when is_integer(PlayerId), PlayerId > 0, is_pid(Pid), is_binary(Incarnation) ->
    gen_server:call(?MODULE, {current_session, PlayerId, Pid, Incarnation});
current_session(_PlayerId, _Pid, _Incarnation) -> false.

-spec unregister_session(pos_integer(), pid(), binary()) -> ok.
unregister_session(PlayerId, Pid, Incarnation) ->
    gen_server:cast(?MODULE, {unregister_session, PlayerId, Pid, Incarnation}).

-spec acknowledge(pos_integer(), binary(), [pos_integer()]) -> ok.
acknowledge(PlayerId, Incarnation, DeliveryIds) ->
    gen_server:cast(?MODULE, {acknowledge, PlayerId, Incarnation, DeliveryIds}).

-spec health() -> map().
health() -> gen_server:call(?MODULE, health).

init([]) ->
    case slg_core_delivery_bus:subscribe(self()) of
        ok -> {ok, #{sessions => #{}, monitors => #{}, outstanding => 0}};
        {error, Reason} -> {stop, {delivery_bus_subscription_failed, Reason}}
    end.

handle_call({activate_session, PlayerId, Pid, Incarnation}, _From, State0) ->
    {State1, _Removed} = remove_player(PlayerId, State0),
    Name = session_name(PlayerId),
    yes = global:re_register_name(Name, Pid),
    Monitor = erlang:monitor(process, Pid),
    Session = #{pid => Pid, incarnation => Incarnation, monitor => Monitor,
        pending => #{}},
    Sessions = maps:get(sessions, State1),
    Monitors = maps:get(monitors, State1),
    State2 = State1#{sessions := Sessions#{PlayerId => Session},
        monitors := Monitors#{Monitor => {PlayerId, Pid, Incarnation}}},
    {reply, {ok, Incarnation}, State2};
handle_call({current_session, PlayerId, Pid, Incarnation}, _From, State) ->
    Current = current_session_in_state(PlayerId, Pid, Incarnation, State)
        andalso current_global(PlayerId, Pid),
    {reply, Current, State};
handle_call({slg_ws_delivery, Delivery}, _From, State) ->
    admit(Delivery, State);
handle_call(health, _From, State) ->
    {reply, #{running => true, sessions => map_size(maps:get(sessions, State)),
        outstanding => maps:get(outstanding, State),
        per_connection_limit => slg_gateway_config:delivery_per_connection_limit(),
        node_limit => slg_gateway_config:delivery_node_limit(),
        mailbox_limit => slg_gateway_config:delivery_mailbox_limit()}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported_request}, State}.

handle_cast({unregister_session, PlayerId, Pid, Incarnation}, State0) ->
    case current_session_in_state(PlayerId, Pid, Incarnation, State0) of
        true ->
            maybe_unregister_global(PlayerId, Pid),
            {State1, _} = remove_player(PlayerId, State0),
            {noreply, State1};
        false -> {noreply, State0}
    end;
handle_cast({acknowledge, PlayerId, Incarnation, DeliveryIds}, State0) ->
    {noreply, release_credits(PlayerId, Incarnation, DeliveryIds, State0)};
handle_cast(_Message, State) -> {noreply, State}.

handle_info({'DOWN', Monitor, process, Pid, _Reason}, State0) ->
    case maps:find(Monitor, maps:get(monitors, State0)) of
        {ok, {PlayerId, Pid, Incarnation}} ->
            case current_session_in_state(PlayerId, Pid, Incarnation, State0) of
                true -> maybe_unregister_global(PlayerId, Pid);
                false -> ok
            end,
            {State1, _} = remove_player(PlayerId, State0),
            {noreply, State1};
        error -> {noreply, State0}
    end;
handle_info(_Info, State) -> {noreply, State}.

terminate(_Reason, State) ->
    _ = slg_core_delivery_bus:unsubscribe(self()),
    maps:foreach(fun(PlayerId, #{pid := Pid}) ->
        maybe_unregister_global(PlayerId, Pid)
    end, maps:get(sessions, State, #{})),
    ok.

-spec admit(map(), map()) -> {reply, accepted | {retry, term()} | {error, term()}, map()}.
admit(Delivery = #{delivery_id := DeliveryId, player_id := PlayerId}, State0)
        when is_integer(DeliveryId), DeliveryId > 0,
            is_integer(PlayerId), PlayerId > 0 ->
    %% 先编码使所有 Gateway 候选对永久坏 payload 得出相同结论；否则正确连接节点之后的
    %% no-connection 候选可能覆盖 permanent 分类，令坏行永远只做 temporary release。
    case slg_gateway_delivery_codec:encode(Delivery) of
        {error, {permanent, _Reason}} = Error -> {reply, Error, State0};
        {ok, Frame} -> admit_frame(PlayerId, DeliveryId, Frame, State0)
    end;
admit(_Delivery, State) -> {reply, {error, {permanent, invalid_delivery}}, State}.

-spec admit_frame(pos_integer(), pos_integer(), binary(), map()) ->
    {reply, accepted | {retry, term()}, map()}.
admit_frame(PlayerId, DeliveryId, Frame, State0) ->
    case maps:find(PlayerId, maps:get(sessions, State0)) of
        error -> {reply, {retry, no_local_connection}, State0};
        {ok, Session = #{pid := Pid, incarnation := Incarnation, pending := Pending}} ->
            case current_global(PlayerId, Pid) andalso is_process_alive(Pid) of
                false -> {reply, {retry, no_local_connection}, State0};
                true when is_map_key(DeliveryId, Pending) ->
                    %% scheduler 在 ACK 前重复 claim 时不能重复占 credit 或重复写 mailbox。
                    {reply, accepted, State0};
                true ->
                    case admission_capacity(Pid, Pending, State0) of
                        busy -> {reply, {retry, busy}, State0};
                        ok ->
                            Pid ! {slg_ws_delivery, Incarnation, DeliveryId, Frame},
                            Session1 = Session#{pending := Pending#{DeliveryId => true}},
                            Sessions = maps:get(sessions, State0),
                            State1 = State0#{sessions := Sessions#{PlayerId => Session1},
                                outstanding := maps:get(outstanding, State0) + 1},
                            {reply, accepted, State1}
                    end
            end
    end.

-spec admission_capacity(pid(), map(), map()) -> ok | busy.
admission_capacity(Pid, Pending, State) ->
    QueueLength = case process_info(Pid, message_queue_len) of
        {message_queue_len, Value} -> Value;
        undefined -> slg_gateway_config:delivery_mailbox_limit()
    end,
    case map_size(Pending) < slg_gateway_config:delivery_per_connection_limit()
            andalso maps:get(outstanding, State) < slg_gateway_config:delivery_node_limit()
            andalso QueueLength < slg_gateway_config:delivery_mailbox_limit() of
        true -> ok;
        false -> busy
    end.

-spec release_credits(pos_integer(), binary(), [term()], map()) -> map().
release_credits(PlayerId, Incarnation, DeliveryIds, State0) ->
    case maps:find(PlayerId, maps:get(sessions, State0)) of
        {ok, Session = #{incarnation := Incarnation, pending := Pending}} ->
            Pending1 = lists:foldl(fun(Id, Acc) -> maps:remove(Id, Acc) end,
                Pending, DeliveryIds),
            Released = map_size(Pending) - map_size(Pending1),
            Sessions = maps:get(sessions, State0),
            State0#{sessions := Sessions#{PlayerId => Session#{pending := Pending1}},
                outstanding := max(0, maps:get(outstanding, State0) - Released)};
        _ -> State0
    end.

-spec remove_player(pos_integer(), map()) -> {map(), non_neg_integer()}.
remove_player(PlayerId, State0) ->
    Sessions0 = maps:get(sessions, State0),
    case maps:take(PlayerId, Sessions0) of
        {#{monitor := Monitor, pending := Pending}, Sessions1} ->
            _ = erlang:demonitor(Monitor, [flush]),
            Monitors1 = maps:remove(Monitor, maps:get(monitors, State0)),
            Removed = map_size(Pending),
            {State0#{sessions := Sessions1, monitors := Monitors1,
                outstanding := max(0, maps:get(outstanding, State0) - Removed)}, Removed};
        error -> {State0, 0}
    end.

-spec current_session_in_state(pos_integer(), pid(), binary(), map()) -> boolean().
current_session_in_state(PlayerId, Pid, Incarnation, State) ->
    case maps:find(PlayerId, maps:get(sessions, State)) of
        {ok, #{pid := Pid, incarnation := Incarnation}} -> true;
        _ -> false
    end.

-spec current_global(pos_integer(), pid()) -> boolean().
current_global(PlayerId, Pid) -> global:whereis_name(session_name(PlayerId)) =:= Pid.

-spec maybe_unregister_global(pos_integer(), pid()) -> ok.
maybe_unregister_global(PlayerId, Pid) ->
    case current_global(PlayerId, Pid) of
        true -> global:unregister_name(session_name(PlayerId));
        false -> ok
    end.

-spec replace_session(pos_integer(), pid()) -> {ok, binary()} | {error, term()}.
replace_session(PlayerId, Pid) ->
    OldPid = global:whereis_name(session_name(PlayerId)),
    case fence_previous_session(OldPid, Pid, PlayerId) of
        ok ->
            Incarnation = new_incarnation(),
            gen_server:call(?MODULE, {activate_session, PlayerId, Pid, Incarnation});
        {error, _Reason} = Error -> Error
    end.

%% The old websocket installs its replaced state before replying.  A bounded
%% monitor fallback prevents a wedged handler from deadlocking login forever;
%% the replacement is published only after the old process is fenced or down.
-spec fence_previous_session(term(), pid(), pos_integer()) -> ok | {error, term()}.
fence_previous_session(OldPid, NewPid, _PlayerId)
        when not is_pid(OldPid); OldPid =:= NewPid ->
    ok;
fence_previous_session(OldPid, _NewPid, PlayerId) ->
    Monitor = erlang:monitor(process, OldPid),
    Ref = make_ref(),
    OldPid ! {slg_session_fence, self(), Ref, PlayerId},
    receive
        {slg_session_fenced, Ref, OldPid} ->
            _ = erlang:demonitor(Monitor, [flush]),
            ok;
        {'DOWN', Monitor, process, OldPid, _Reason} -> ok
    after 1000 ->
        exit(OldPid, kill),
        receive
            {'DOWN', Monitor, process, OldPid, _Reason} -> ok
        after 1000 ->
            _ = erlang:demonitor(Monitor, [flush]),
            {error, session_fence_timeout}
        end
    end.

-spec session_name(pos_integer()) -> {slg_gateway_session, pos_integer()}.
session_name(PlayerId) -> {slg_gateway_session, PlayerId}.

-spec new_incarnation() -> binary().
new_incarnation() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).
