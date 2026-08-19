-module(slg_gateway_tests).

-include_lib("eunit/include/eunit.hrl").

building_upgrade_response_projection_test() ->
    %% command replay 需要保留顶层 task_id，但该内部字段不能穿透已发布的响应 schema。
    DomainResult = #{building => #{building_id => 11, slot_no => 1,
            building_type => <<"wood_field">>, level => 1, state => <<"upgrading">>,
            version => 2, finish_at => 123456, task_id => <<"task-12345678">>},
        resources => [#{resource_type => <<"wood">>, amount => 900, capacity => 10000,
            rate_per_second => 1, version => 2}],
        task_id => <<"task-12345678">>},
    Payload = maps:with([building, resources], DomainResult),
    ?assertMatch({ok, _}, slg_protocol_api:encode_payload(
        upgrade_city_building_response, Payload)),
    ?assertEqual(false, maps:is_key(task_id, Payload)).

world_readiness_rejects_unavailable_and_registry_drift_test() ->
    ?assertNot(slg_gateway_world_client:probe_nodes([], 25)),
    %% 当前节点被服务发现误报但 world bootstrap 不存在时，也不能把进程可达当成 ready。
    ?assertNot(slg_gateway_world_client:probe_nodes([node()], 50)).

parallel_world_readiness_finds_ready_and_cleans_batch_test() ->
    MessagesBefore = element(2, process_info(self(), messages)),
    Started = erlang:monotonic_time(millisecond),
    Probe = fun
        ('ready@probe', _Timeout) -> receive after 10 -> true end;
        (_BadNode, Timeout) -> receive after Timeout + 100 -> false end
    end,
    ?assert(slg_gateway_world_client:probe_nodes(
        ['bad-one@probe', 'bad-two@probe', 'ready@probe'], 80, Probe)),
    ?assert(erlang:monotonic_time(millisecond) - Started < 80),
    receive after 20 -> ok end,
    ?assertEqual(MessagesBefore, element(2, process_info(self(), messages))).

bounded_async_world_admission_test() ->
    ok = setup_dispatcher(),
    try
            Started = erlang:monotonic_time(millisecond),
            ?assertEqual(ok, slg_gateway_world_dispatcher:request(
                self(), <<"request-0001">>, [1, 0, 0, 1])),
            ?assert(erlang:monotonic_time(millisecond) - Started < 100),
            Worker = receive
                {world_test_started, Pid} -> Pid
            after 500 -> error(world_worker_not_started)
            end,
            ?assertEqual({error, busy}, slg_gateway_world_dispatcher:request(
                self(), <<"request-0002">>, [1, 1, 1, 1])),
            Worker ! {release_world_test, {ok, view(0, 0)}},
            receive
                {world_view_result, <<"request-0001">>, {ok, _}} -> ok
            after 500 -> error(world_result_timeout)
            end,
        ?assertEqual(ok, eventually(fun() ->
            maps:get(in_flight, slg_gateway_world_dispatcher:health()) =:= 0
        end, 500))
    after cleanup_dispatcher(ok)
    end.

caller_exit_does_not_leak_admission_test() ->
    ok = setup_dispatcher(),
    try
            Caller = spawn(fun() ->
                ok = slg_gateway_world_dispatcher:request(
                    self(), <<"request-lost">>, [1, 0, 0, 1]),
                receive stop -> ok end
            end),
            Worker = receive
                {world_test_started, Pid} -> Pid
            after 500 -> error(world_worker_not_started)
            end,
            exit(Caller, kill),
            Worker ! {release_world_test, {ok, view(0, 0)}},
        ?assertEqual(ok, eventually(fun() ->
            maps:get(in_flight, slg_gateway_world_dispatcher:health()) =:= 0
        end, 500))
    after cleanup_dispatcher(ok)
    end.

unavailable_world_request_is_correlated_and_releases_admission_test() ->
    ok = setup_dispatcher(),
    try
        ?assertEqual(ok, slg_gateway_world_dispatcher:request(
            self(), <<"request-unavailable">>, [1, 0, 0, 99])),
        receive
            {world_view_result, <<"request-unavailable">>,
                    {error, #{code := world_service_unavailable, retryable := true}}} -> ok
        after 500 -> error(world_unavailable_result_timeout)
        end,
        ?assertEqual(ok, eventually(fun() ->
            maps:get(in_flight, slg_gateway_world_dispatcher:health()) =:= 0
        end, 500))
    after cleanup_dispatcher(ok)
    end.

slow_world_query_does_not_block_websocket_control_test() ->
    ok = setup_dispatcher(),
    try
            {ok, Payload} = slg_protocol_api:encode_payload(get_map_view_request,
                #{world_id => 1, center_x => 0, center_y => 0, radius => 1}),
            {ok, Envelope} = slg_protocol_api:encode_envelope(#{
                message_type => slg_protocol_api:message_type(get_map_view_request),
                correlation_id => <<"map-correlation">>, command_id => <<"map-command-0001">>,
                actor_id => 7, payload => Payload}),
            State0 = #{authenticated => true, account_id => 3, player_id => 7,
                auth_timer => undefined, metrics_counted => false,
                pending_world_views => #{}},
            {[], State1} = slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
            Worker = receive
                {world_test_started, Pid} -> Pid
            after 500 -> error(world_worker_not_started)
            end,
            Started = erlang:monotonic_time(millisecond),
            {[{binary, _Frame}, {close, 1008, <<"session replaced">>}], State1} =
                slg_gateway_ws_handler:websocket_info({slg_session_replaced, 7}, State1),
        ?assert(erlang:monotonic_time(millisecond) - Started < 100),
        Worker ! {release_world_test, {ok, view(0, 0)}}
    after cleanup_dispatcher(ok)
    end.

world_build_uses_supervised_async_route_test() ->
    ok = setup_dispatcher(),
    try
        {ok, Payload} = slg_protocol_api:encode_payload(start_world_build_request,
            #{world_id => 1, x => 3, y => 2, building_type => <<"fort">>}),
        CommandId = <<"world-build-command-0001">>,
        {ok, Envelope} = slg_protocol_api:encode_envelope(#{
            message_type => slg_protocol_api:message_type(start_world_build_request),
            correlation_id => <<"world-build-correlation">>, command_id => CommandId,
            actor_id => 7, payload => Payload}),
        State0 = #{authenticated => true, account_id => 3, player_id => 7,
            auth_timer => undefined, metrics_counted => false, pending_world_views => #{}},
        {[], State1} = slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
        Worker = receive {world_test_started, Pid} -> Pid
        after 500 -> error(world_build_worker_not_started)
        end,
        Result = #{building => #{building_id => 11, world_id => 1, player_id => 7,
            x => 3, y => 2, building_type => <<"fort">>, state => <<"constructing">>,
            task_id => <<"world-task-0001">>, started_at => 100, finish_at => 220,
            version => 1}, resources => []},
        Worker ! {release_world_test, {ok, Result}},
        ResponseInfo = receive
            Message = {world_view_result, CommandId, _} -> Message
        after 500 -> error(world_build_result_timeout)
        end,
        {[{binary, Frame}], State2} =
            slg_gateway_ws_handler:websocket_info(ResponseInfo, State1),
        ?assertEqual(#{}, maps:get(pending_world_views, State2)),
        {ok, #{message_type := <<"world.build.start.response.v1">>, payload := ResponsePayload}} =
            slg_protocol_api:decode_envelope(Frame),
        ?assertMatch({ok, #{building := #{building_id := 11}}},
            slg_protocol_api:decode_payload(start_world_build_response, ResponsePayload))
    after cleanup_dispatcher(ok)
    end.

start_march_uses_supervised_async_route_test() ->
    ok = setup_dispatcher(),
    try
        Request = #{troop_id => 8, world_id => 1, start_x => 31, start_y => 2,
            target_x => 32, target_y => 2},
        {ok, Payload} = slg_protocol_api:encode_payload(start_march_request, Request),
        CommandId = <<"march-command-0001">>,
        {ok, Envelope} = slg_protocol_api:encode_envelope(#{
            message_type => slg_protocol_api:message_type(start_march_request),
            correlation_id => <<"march-correlation">>, command_id => CommandId,
            actor_id => 7, payload => Payload}),
        State0 = #{authenticated => true, account_id => 3, player_id => 7,
            auth_timer => undefined, metrics_counted => false, pending_world_views => #{}},
        {[], State1} = slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
        ResponseInfo = receive Message = {world_view_result, CommandId, _} -> Message
        after 500 -> error(march_result_timeout)
        end,
        {[{binary, Frame}], State2} =
            slg_gateway_ws_handler:websocket_info(ResponseInfo, State1),
        ?assertEqual(#{}, maps:get(pending_world_views, State2)),
        {ok, #{message_type := <<"world.march.start.response.v1">>,
            payload := ResponsePayload}} = slg_protocol_api:decode_envelope(Frame),
        ?assertMatch({ok, #{march := #{march_id := 42, troop_id := 8}}},
            slg_protocol_api:decode_payload(start_march_response, ResponsePayload))
    after cleanup_dispatcher(ok)
    end.

world_task_status_uses_authenticated_async_route_test() ->
    ok = setup_dispatcher(),
    try
        TaskId = <<"world-task-0001">>,
        {ok, Payload} = slg_protocol_api:encode_payload(get_task_status_request,
            #{task_id => TaskId}),
        CommandId = <<"task-status-command-0001">>,
        {ok, Envelope} = slg_protocol_api:encode_envelope(#{
            message_type => slg_protocol_api:message_type(get_task_status_request),
            correlation_id => <<"task-status-correlation">>, command_id => CommandId,
            actor_id => 7, payload => Payload}),
        State0 = #{authenticated => true, account_id => 3, player_id => 7,
            auth_timer => undefined, metrics_counted => false, pending_world_views => #{}},
        {[], State1} = slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
        ResponseInfo = receive Message = {world_view_result, CommandId, _} -> Message
        after 500 -> error(task_status_result_timeout)
        end,
        {[{binary, Frame}], State2} =
            slg_gateway_ws_handler:websocket_info(ResponseInfo, State1),
        ?assertEqual(#{}, maps:get(pending_world_views, State2)),
        {ok, #{message_type := <<"world.task.status.response.v1">>,
            payload := ResponsePayload}} = slg_protocol_api:decode_envelope(Frame),
        ?assertMatch({ok, #{task := #{task_id := TaskId, status := <<"succeeded">>}}},
            slg_protocol_api:decode_payload(get_task_status_response, ResponsePayload))
    after cleanup_dispatcher(ok)
    end.

oversized_world_response_returns_stable_protocol_error_test() ->
    RequestId = <<"oversized-map-command">>,
    RequestEnvelope = #{correlation_id => <<"oversized-map-correlation">>,
        command_id => RequestId},
    State = #{authenticated => true, account_id => 3, player_id => 7,
        auth_timer => undefined, metrics_counted => false,
        pending_world_views => #{RequestId => RequestEnvelope}},
    WorstTile = #{x => 16#FFFFFFFF, y => 16#FFFFFFFF,
        terrain_type => <<"0123456789abcdef">>, passable => true,
        move_cost => 16#FFFFFFFF, version => 16#FFFFFFFFFFFFFFFF},
    View = #{world_id => 1, center_x => 0, center_y => 0,
        min_x => 0, min_y => 0, max_x => 63, max_y => 63,
        tiles => lists:duplicate(1521, WorstTile)},
    {[{binary, ErrorFrame}], ResultState} = slg_gateway_ws_handler:websocket_info(
        {world_view_result, RequestId, {ok, View}}, State),
    ?assertEqual(#{}, maps:get(pending_world_views, ResultState)),
    {ok, #{message_type := <<"error.response.v1">>, payload := ErrorPayload,
        correlation_id := <<"oversized-map-correlation">>, command_id := RequestId}} =
        slg_protocol_api:decode_envelope(ErrorFrame),
    {ok, #{error_code := <<"response_encoding_failed">>, retryable := false}} =
        slg_protocol_api:decode_payload(error_response, ErrorPayload).

map_view_buildings_are_projected_through_whitelist_test() ->
    RequestId = <<"map-buildings-command">>,
    Envelope = #{correlation_id => <<"map-buildings-correlation">>, command_id => RequestId},
    State = #{authenticated => true, account_id => 3, player_id => 7,
        auth_timer => undefined, metrics_counted => false,
        pending_world_views => #{RequestId => {get_map_view_response, Envelope}}},
    Building = #{building_id => 11, player_id => 9, x => 3, y => 2,
        building_type => <<"fort">>, state => <<"constructing">>, finish_at => 220,
        owner_epoch => 4, internal_only => true},
    View = (view(3, 2))#{buildings => [Building]},
    {[{binary, Frame}], _} = slg_gateway_ws_handler:websocket_info(
        {world_view_result, RequestId, {ok, View}}, State),
    {ok, #{payload := Payload}} = slg_protocol_api:decode_envelope(Frame),
    {ok, #{buildings := [PublicBuilding]}} = slg_protocol_api:decode_payload(
        get_map_view_response, Payload),
    ?assertEqual(#{building_id => 11, player_id => 9, x => 3, y => 2,
        building_type => <<"fort">>, state => <<"constructing">>, finish_at => 220},
        PublicBuilding).

-spec setup_dispatcher() -> ok.
setup_dispatcher() ->
    ok = application:set_env(slg_gateway, world_client_module,
        slg_gateway_world_test_client),
    ok = application:set_env(slg_gateway, world_test_controller, self()),
    ok = application:set_env(slg_gateway, world_max_in_flight, 1),
    {ok, RequestSup} = slg_gateway_world_request_sup:start_link(),
    unlink(RequestSup),
    {ok, Dispatcher} = slg_gateway_world_dispatcher:start_link(),
    unlink(Dispatcher),
    ok.

-spec cleanup_dispatcher(term()) -> ok.
cleanup_dispatcher(_Context) ->
    stop(slg_gateway_world_dispatcher),
    stop(slg_gateway_world_request_sup),
    ok = application:unset_env(slg_gateway, world_client_module),
    ok = application:unset_env(slg_gateway, world_test_controller),
    ok = application:unset_env(slg_gateway, world_max_in_flight),
    flush_world_messages().

-spec stop(atom()) -> ok.
stop(Name) ->
    case whereis(Name) of
        undefined -> ok;
        Pid -> exit(Pid, shutdown), wait_stopped(Name, 500)
    end.

-spec wait_stopped(atom(), integer()) -> ok.
wait_stopped(_Name, Remaining) when Remaining =< 0 -> ok;
wait_stopped(Name, Remaining) ->
    case whereis(Name) of
        undefined -> ok;
        _ -> receive after 10 -> wait_stopped(Name, Remaining - 10) end
    end.

-spec eventually(fun(() -> boolean()), integer()) -> ok | {error, timeout}.
eventually(_Fun, Remaining) when Remaining =< 0 -> {error, timeout};
eventually(Fun, Remaining) ->
    case Fun() of
        true -> ok;
        false -> receive after 10 -> eventually(Fun, Remaining - 10) end
    end.

-spec flush_world_messages() -> ok.
flush_world_messages() ->
    receive
        {world_test_started, _} -> flush_world_messages();
        {world_view_result, _, _} -> flush_world_messages()
    after 0 -> ok
    end.

-spec view(non_neg_integer(), non_neg_integer()) -> map().
view(X, Y) -> #{world_id => 1, center_x => X, center_y => Y,
    min_x => X, min_y => Y, max_x => X, max_y => Y, tiles => [], buildings => []}.
