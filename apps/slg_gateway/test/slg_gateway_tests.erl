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

scheduler_readiness_rejects_unavailable_and_registry_drift_test() ->
    ?assertNot(slg_gateway_scheduler_client:probe_nodes([], 25)),
    %% 仅节点可达不代表 durable delivery worker 与存储路径可用。
    ?assertNot(slg_gateway_scheduler_client:probe_nodes([node()], 50)).

parallel_scheduler_readiness_finds_ready_and_cleans_batch_test() ->
    MessagesBefore = element(2, process_info(self(), messages)),
    Started = erlang:monotonic_time(millisecond),
    Probe = fun
        ('ready@probe', _Timeout) -> receive after 10 -> true end;
        (_BadNode, Timeout) -> receive after Timeout + 100 -> false end
    end,
    ?assert(slg_gateway_scheduler_client:probe_nodes(
        ['bad-one@probe', 'bad-two@probe', 'ready@probe'], 80, Probe)),
    ?assert(erlang:monotonic_time(millisecond) - Started < 80),
    receive after 20 -> ok end,
    ?assertEqual(MessagesBefore, element(2, process_info(self(), messages))).

scheduler_readiness_uses_one_bounded_deadline_test() ->
    Started = erlang:monotonic_time(millisecond),
    Slow = fun(_Node, Timeout) -> receive after Timeout + 100 -> false end end,
    ?assertNot(slg_gateway_scheduler_client:probe_nodes(
        ['slow-one@probe', 'slow-two@probe', 'slow-three@probe'], 40, Slow)),
    ?assert(erlang:monotonic_time(millisecond) - Started < 140).

scheduler_readiness_caps_and_rotates_large_candidate_sets_test() ->
    Nodes = [list_to_atom("scheduler-probe-" ++ integer_to_list(N)) ||
        N <- lists:seq(1, 20)],
    {First, NextRotation} =
        slg_gateway_scheduler_client:select_probe_nodes_for_test(Nodes, 0),
    {Second, _} = slg_gateway_scheduler_client:select_probe_nodes_for_test(
        Nodes, NextRotation),
    ?assertEqual(8, length(First)),
    ?assertEqual(8, length(Second)),
    ?assertNotEqual(First, Second),
    Parent = self(),
    Probe = fun(Node, _Timeout) -> Parent ! {bounded_probe, Node}, false end,
    ?assertNot(slg_gateway_scheduler_client:probe_nodes(Nodes, 100, Probe)),
    ?assertEqual(8, length(collect_tagged_messages(bounded_probe, []))).

scheduler_readiness_single_flight_and_dual_ttl_cache_test() ->
    with_scheduler_client(fun() ->
        Nodes = [list_to_atom("scheduler-cache-" ++ integer_to_list(N)) ||
            N <- lists:seq(1, 16)],
        Parent = self(),
        SlowFailure = fun(Node, _Timeout) ->
            Parent ! {failure_probe, Node},
            receive after 30 -> false end
        end,
        Callers = [spawn(fun() ->
            Parent ! {health_result, slg_gateway_scheduler_client:health_for_test(
                Nodes, 100, SlowFailure)}
        end) || _ <- lists:seq(1, 20)],
        lists:foreach(fun(_Pid) ->
            receive {health_result, #{scheduler_ready := false}} -> ok
            after 1000 -> error(readiness_result_timeout)
            end
        end, Callers),
        ?assertEqual(8, length(collect_tagged_messages(failure_probe, []))),
        ?assertEqual(8, maps:get(rotation,
            sys:get_state(slg_gateway_scheduler_client))),
        ?assertMatch(#{scheduler_ready := false},
            slg_gateway_scheduler_client:health_for_test(Nodes, 100, SlowFailure)),
        ?assertEqual([], collect_tagged_messages(failure_probe, [])),
        ok = slg_gateway_scheduler_client:reset_cache_for_eunit(),
        Success = fun(Node, _Timeout) -> Parent ! {success_probe, Node}, true end,
        ?assertMatch(#{scheduler_ready := true},
            slg_gateway_scheduler_client:health_for_test(Nodes, 100, Success)),
        %% 成功窗口必须保留；否则下一次成功 TTL 过期会轮到未知窗口并抖成 false。
        ?assertEqual(0, maps:get(rotation,
            sys:get_state(slg_gateway_scheduler_client))),
        ?assertMatch(#{scheduler_ready := true},
            slg_gateway_scheduler_client:health_for_test(Nodes, 100, Success)),
        ?assert(length(collect_tagged_messages(success_probe, [])) =< 8)
    end).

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
    Session = setup_current_session(7),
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
                pending_world_views => #{}, session_incarnation =>
                    maps:get(incarnation, Session), replaced => false},
            {[], State1} = slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
            Worker = receive
                {world_test_started, Pid} -> Pid
            after 500 -> error(world_worker_not_started)
            end,
            Started = erlang:monotonic_time(millisecond),
            {[{binary, _Frame}, {close, 1008, <<"session replaced">>}], ReplacedState} =
                slg_gateway_ws_handler:websocket_info({slg_session_replaced, 7}, State1),
        ?assertEqual(true, maps:get(replaced, ReplacedState)),
        ?assert(erlang:monotonic_time(millisecond) - Started < 100),
        Worker ! {release_world_test, {ok, view(0, 0)}}
    after
        cleanup_dispatcher(ok),
        cleanup_current_session(Session)
    end.

world_build_uses_supervised_async_route_test() ->
    Session = setup_current_session(7),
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
            auth_timer => undefined, metrics_counted => false, pending_world_views => #{},
            session_incarnation => maps:get(incarnation, Session), replaced => false},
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
    after
        cleanup_dispatcher(ok),
        cleanup_current_session(Session)
    end.

start_march_uses_supervised_async_route_test() ->
    Session = setup_current_session(7),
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
            auth_timer => undefined, metrics_counted => false, pending_world_views => #{},
            session_incarnation => maps:get(incarnation, Session), replaced => false},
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
    after
        cleanup_dispatcher(ok),
        cleanup_current_session(Session)
    end.

world_task_status_uses_authenticated_async_route_test() ->
    Session = setup_current_session(7),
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
            auth_timer => undefined, metrics_counted => false, pending_world_views => #{},
            session_incarnation => maps:get(incarnation, Session), replaced => false},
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
    after
        cleanup_dispatcher(ok),
        cleanup_current_session(Session)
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

delivery_codec_projects_binary_json_keys_test() ->
    Delivery = delivery(1, 7, <<"march.arrived.v1">>, #{
        <<"march_id">> => 9, <<"troop_id">> => 8, <<"world_id">> => 1,
        <<"state">> => <<"awaiting_source_confirm">>, <<"x">> => 32, <<"y">> => 2,
        <<"source_confirm_task_id">> => <<"confirm-task-0001">>}),
    {ok, Frame} = slg_gateway_delivery_codec:encode(Delivery),
    {ok, #{message_type := <<"ws.delivery.v1">>, actor_id := 7,
        payload := WrapperPayload}} = slg_protocol_api:decode_envelope(Frame),
    {ok, #{delivery_id := 1, event_type := <<"march.changed.v1">>,
        payload := EventPayload}} = slg_protocol_api:decode_payload(ws_delivery, WrapperPayload),
    ?assertMatch({ok, #{march_id := 9, task_id := <<"confirm-task-0001">>}},
        slg_protocol_api:decode_payload(march_changed, EventPayload)),
    ?assertEqual({error, {permanent, unsupported_event_type}},
        slg_gateway_delivery_codec:encode(
            Delivery#{event_type := <<"account.created.v1">>})).

delivery_codec_covers_frozen_event_allowlist_and_frame_boundary_test() ->
    Cases = [
        {<<"march.started.v1">>, #{march_id => 1, troop_id => 2, world_id => 1,
            state => <<"marching">>, arrival_task_id => <<"arrival-task">>},
            march_changed, <<"march.changed.v1">>, <<"arrival-task">>},
        {<<"march.arrived.v1">>, #{march_id => 1, troop_id => 2, world_id => 1,
            state => <<"awaiting_source_confirm">>, x => 8, y => 9,
            source_confirm_task_id => <<"confirm-task">>},
            march_changed, <<"march.changed.v1">>, <<"confirm-task">>},
        {<<"march.completed.v1">>, #{march_id => 1, troop_id => 2, world_id => 1,
            state => <<"completed">>, x => 8, y => 9},
            march_changed, <<"march.changed.v1">>, <<>>},
        {<<"tile.changed.v1">>, #{world_id => 1, x => 8, y => 9, building_id => 3,
            building_state => <<"completed">>, task_id => <<"fort-task">>},
            tile_changed, <<"tile.changed.v1">>, <<"fort-task">>},
        {<<"task.changed.v1">>, #{task_id => <<"task-id">>, task_type => <<"type.v1">>,
            status => <<"pending">>, aggregate_id => 3},
            task_changed, <<"task.changed.v1">>, <<"task-id">>}
    ],
    lists:foreach(fun({SourceType, Payload, PayloadType, WireType, ExpectedTaskId}) ->
        {ok, Frame} = slg_gateway_delivery_codec:encode(
            delivery(11, 7, SourceType, Payload)),
        {ok, #{payload := WrapperPayload}} = slg_protocol_api:decode_envelope(Frame),
        {ok, #{event_type := WireType, payload := EventPayload}} =
            slg_protocol_api:decode_payload(ws_delivery, WrapperPayload),
        {ok, Projected} = slg_protocol_api:decode_payload(PayloadType, EventPayload),
        ?assertEqual(ExpectedTaskId, maps:get(task_id, Projected, <<>>))
    end, Cases),
    Oversized = delivery(12, 7, <<"task.changed.v1">>, #{
        task_id => binary:copy(<<"x">>, 65536), task_type => <<"type.v1">>,
        status => <<"pending">>, aggregate_id => 3}),
    ?assertMatch({error, {permanent, _}},
        slg_gateway_delivery_codec:encode(Oversized)).

delivery_ack_validation_rejects_zero_and_over_batch_before_routing_test() ->
    Session = setup_current_session(7),
    State = #{authenticated => true, account_id => 3, player_id => 7,
        session_incarnation => maps:get(incarnation, Session), replaced => false,
        auth_timer => undefined,
        metrics_counted => false, pending_world_views => #{}},
    try
        lists:foreach(fun(Ids) ->
            {ok, Payload} = slg_protocol_api:encode_payload(
                ack_ws_deliveries_request, #{delivery_ids => Ids}),
            {ok, Request} = slg_protocol_api:encode_envelope(#{
                message_type => slg_protocol_api:message_type(ack_ws_deliveries_request),
                correlation_id => <<"ack-correlation">>, command_id => <<"ack-command-0001">>,
                actor_id => 7, payload => Payload}),
            {[{binary, Response}], State} =
                slg_gateway_ws_handler:websocket_handle({binary, Request}, State),
            {ok, #{message_type := <<"error.response.v1">>, payload := ErrorPayload}} =
                slg_protocol_api:decode_envelope(Response),
            {ok, #{error_code := <<"invalid_delivery_ack_payload">>, retryable := false}} =
                slg_protocol_api:decode_payload(error_response, ErrorPayload)
        end, [[0], lists:seq(1, 33)])
    after cleanup_current_session(Session)
    end.

delivery_admission_is_bounded_idempotent_and_incarnation_fenced_test() ->
    Pg = ensure_delivery_pg(),
    {ok, Admission} = slg_gateway_delivery_admission:start_link(),
    unlink(Admission),
    Parent = self(),
    Receiver = spawn(fun() -> delivery_receiver(Parent, bounded) end),
    ok = application:set_env(slg_gateway, delivery_per_connection_limit, 1),
    ok = application:set_env(slg_gateway, delivery_node_limit, 1),
    try
        {ok, Incarnation} = slg_gateway_api:register_session(7, Receiver),
        Delivery1 = delivery(1, 7, <<"task.changed.v1">>, #{
            task_id => <<"task-00000001">>, task_type => <<"world.fort.complete.v1">>,
            status => <<"pending">>, aggregate_id => 9}),
        accepted = gen_server:call(Admission, {slg_ws_delivery, Delivery1}),
        %% 同一 ID 在 ACK 前重放不重复写 mailbox，也不重复占 credit。
        accepted = gen_server:call(Admission, {slg_ws_delivery, Delivery1}),
        receive {bounded, {slg_ws_delivery, Incarnation, 1, Frame}}
                when is_binary(Frame) -> ok
        after 100 -> ?assert(false)
        end,
        receive {bounded, {slg_ws_delivery, Incarnation, 1, _}} -> ?assert(false)
        after 0 -> ok
        end,
        Delivery2 = Delivery1#{delivery_id := 2, event_id := <<"event-00000002">>},
        ?assertEqual({retry, busy},
            gen_server:call(Admission, {slg_ws_delivery, Delivery2})),
        ok = slg_gateway_api:acknowledge_deliveries(7, Incarnation, [1]),
        ?assertEqual(ok, eventually(fun() ->
            maps:get(outstanding, slg_gateway_delivery_admission:health()) =:= 0
        end, 500)),
        accepted = gen_server:call(Admission, {slg_ws_delivery, Delivery2})
    after
        Receiver ! stop,
        stop(slg_gateway_delivery_admission),
        ok = application:unset_env(slg_gateway, delivery_per_connection_limit),
        ok = application:unset_env(slg_gateway, delivery_node_limit),
        cleanup_delivery_pg(Pg),
        flush_delivery_messages()
    end.

session_replacement_routes_only_to_new_connection_test() ->
    Pg = ensure_delivery_pg(),
    {ok, Admission} = slg_gateway_delivery_admission:start_link(),
    unlink(Admission),
    Parent = self(),
    Old = spawn(fun() -> delivery_receiver(Parent, old) end),
    New = spawn(fun() -> delivery_receiver(Parent, new) end),
    try
        {ok, _OldIncarnation} = slg_gateway_api:register_session(8, Old),
        {ok, NewIncarnation} = slg_gateway_api:register_session(8, New),
        receive {old, {slg_session_fenced, 8}} -> ok after 100 -> ?assert(false) end,
        accepted = gen_server:call(Admission, {slg_ws_delivery,
            delivery(3, 8, <<"tile.changed.v1">>, #{world_id => 1, x => 2, y => 3,
                building_id => 10, building_state => <<"completed">>,
                task_id => <<"task-00000003">>})}),
        receive {new, {slg_ws_delivery, NewIncarnation, 3, _Frame}} -> ok
        after 100 -> ?assert(false)
        end,
        receive {old, {slg_ws_delivery, _, 3, _}} -> ?assert(false) after 0 -> ok end
    after
        exit(Old, kill), exit(New, kill), stop(slg_gateway_delivery_admission),
        cleanup_delivery_pg(Pg)
    end.

session_replacement_publishes_only_after_old_fence_test() ->
    Pg = ensure_delivery_pg(),
    {ok, Admission} = slg_gateway_delivery_admission:start_link(),
    unlink(Admission),
    Parent = self(),
    Old = spawn(fun() -> fence_barrier_receiver(Parent) end),
    New = spawn(fun() -> delivery_receiver(Parent, new) end),
    try
        {ok, OldIncarnation} = slg_gateway_api:register_session(9, Old),
        _Caller = spawn(fun() ->
            Parent ! {replacement_result, slg_gateway_api:register_session(9, New)}
        end),
        receive {fence_waiting, Old} -> ok after 500 -> ?assert(false) end,
        ?assertEqual(Old, global:whereis_name({slg_gateway_session, 9})),
        ?assert(slg_gateway_delivery_admission:current_session(
            9, Old, OldIncarnation)),
        receive {replacement_result, _} -> ?assert(false) after 0 -> ok end,
        Old ! release_fence,
        NewIncarnation = receive
            {replacement_result, {ok, Incarnation}} -> Incarnation
        after 500 -> error(replacement_registration_timeout)
        end,
        ?assertEqual(New, global:whereis_name({slg_gateway_session, 9})),
        ?assertNot(slg_gateway_delivery_admission:current_session(
            9, Old, OldIncarnation)),
        ?assert(slg_gateway_delivery_admission:current_session(
            9, New, NewIncarnation))
    after
        exit(Old, kill), exit(New, kill), stop(slg_gateway_delivery_admission),
        cleanup_delivery_pg(Pg)
    end.

websocket_ignores_stale_delivery_incarnation_test() ->
    State = #{authenticated => true, account_id => 3, player_id => 7,
        session_incarnation => <<"current">>, replaced => false, auth_timer => undefined,
        metrics_counted => false, pending_world_views => #{}},
    {[], State} = slg_gateway_ws_handler:websocket_info(
        {slg_ws_delivery, <<"stale">>, 1, <<1>>}, State),
    {[{binary, <<2>>}], State} = slg_gateway_ws_handler:websocket_info(
        {slg_ws_delivery, <<"current">>, 1, <<2>>}, State),
    {[{binary, _}, {close, 1008, <<"session replaced">>}], Replaced} =
        slg_gateway_ws_handler:websocket_info({slg_session_replaced, 7}, State),
    {[], Replaced} = slg_gateway_ws_handler:websocket_info(
        {slg_ws_delivery, <<"current">>, 2, <<3>>}, Replaced),
    {[{close, 1008, <<"session replaced">>}], Replaced} =
        slg_gateway_ws_handler:websocket_handle({binary, <<1>>}, Replaced).

websocket_fence_rejects_queued_command_ack_and_late_world_result_test() ->
    RequestId = <<"late-world-command">>,
    Envelope = #{correlation_id => <<"late-world-correlation">>, command_id => RequestId},
    State = #{authenticated => true, account_id => 3, player_id => 7,
        session_incarnation => <<"old-incarnation">>, replaced => false,
        auth_timer => undefined, metrics_counted => false,
        pending_world_views => #{RequestId => {get_map_view_response, Envelope}}},
    Ref = make_ref(),
    {[{binary, _}, {close, 1008, <<"session replaced">>}], Replaced} =
        slg_gateway_ws_handler:websocket_info(
            {slg_session_fence, self(), Ref, 7}, State),
    receive {slg_session_fenced, Ref, Self} when Self =:= self() -> ok
    after 100 -> ?assert(false)
    end,
    ?assertEqual(#{}, maps:get(pending_world_views, Replaced)),
    {[{close, 1008, <<"session replaced">>}], Replaced} =
        slg_gateway_ws_handler:websocket_handle({binary, <<"queued-command">>}, Replaced),
    {ok, AckPayload} = slg_protocol_api:encode_payload(
        ack_ws_deliveries_request, #{delivery_ids => [1]}),
    {ok, AckFrame} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(ack_ws_deliveries_request),
        correlation_id => <<"late-ack-correlation">>, command_id => <<"late-ack-command">>,
        actor_id => 7, payload => AckPayload}),
    {[{close, 1008, <<"session replaced">>}], Replaced} =
        slg_gateway_ws_handler:websocket_handle({binary, AckFrame}, Replaced),
    {[], Replaced} = slg_gateway_ws_handler:websocket_info(
        {world_view_result, RequestId, {ok, view(0, 0)}}, Replaced).

stale_incarnation_is_fenced_before_authenticated_dispatch_test() ->
    Session = setup_current_session(7),
    try
        State = #{authenticated => true, account_id => 3, player_id => 7,
            session_incarnation => <<"stale-incarnation">>, replaced => false,
            auth_timer => undefined, metrics_counted => false, pending_world_views => #{}},
        {[{binary, _}, {close, 1008, <<"session replaced">>}], Replaced} =
            slg_gateway_ws_handler:websocket_handle({binary, <<"old-command">>}, State),
        ?assert(maps:get(replaced, Replaced))
    after cleanup_current_session(Session)
    end.

scheduler_ack_candidates_share_one_deadline_test() ->
    Parent = self(),
    Call = fun(Node, _PlayerId, _Ids, Remaining) ->
        Parent ! {attempt, Node, Remaining},
        case Node of
            first -> receive after 30 -> {error, #{class => retryable,
                code => unavailable, retryable => true}} end;
            second -> {ok, #{acked => 1, already_acked => 0}}
        end
    end,
    Started = erlang:monotonic_time(millisecond),
    ?assertMatch({ok, #{acked := 1}},
        slg_gateway_scheduler_client:try_ack_nodes_for_test(
            [first, second], 7, [1], 80, Call)),
    ?assert(erlang:monotonic_time(millisecond) - Started < 80),
    FirstRemaining = receive {attempt, first, R1} -> R1 after 100 -> 0 end,
    SecondRemaining = receive {attempt, second, R2} -> R2 after 100 -> 0 end,
    ?assert(FirstRemaining > SecondRemaining),
    ?assert(SecondRemaining > 0).

-spec delivery(pos_integer(), pos_integer(), binary(), map()) -> map().
delivery(DeliveryId, PlayerId, EventType, Payload) ->
    #{delivery_id => DeliveryId, player_id => PlayerId,
        event_id => <<"event-00000001">>, event_type => EventType,
        correlation_id => <<"delivery-correlation">>, payload => Payload,
        payload_version => 1, occurred_at => 1700000000, attempts => 1,
        claim_owner => <<"owner">>}.

-spec ensure_delivery_pg() -> owned | shared.
ensure_delivery_pg() ->
    case whereis(slg_core_pg) of
        undefined ->
            {ok, Pid} = pg:start_link(slg_core_pg),
            unlink(Pid),
            owned;
        _ -> shared
    end.

-spec setup_current_session(pos_integer()) -> map().
setup_current_session(PlayerId) ->
    Pg = ensure_delivery_pg(),
    {ok, Admission} = slg_gateway_delivery_admission:start_link(),
    unlink(Admission),
    {ok, Incarnation} = slg_gateway_api:register_session(PlayerId, self()),
    #{pg => Pg, admission => Admission, player_id => PlayerId,
        incarnation => Incarnation}.

-spec cleanup_current_session(map()) -> ok.
cleanup_current_session(#{pg := Pg, player_id := PlayerId, incarnation := Incarnation}) ->
    ok = slg_gateway_api:unregister_session(PlayerId, self(), Incarnation),
    _ = slg_gateway_delivery_admission:health(),
    stop(slg_gateway_delivery_admission),
    cleanup_delivery_pg(Pg).

-spec cleanup_delivery_pg(owned | shared) -> ok.
cleanup_delivery_pg(owned) -> stop(slg_core_pg);
cleanup_delivery_pg(shared) -> ok.

-spec delivery_receiver(pid(), atom()) -> ok.
delivery_receiver(Parent, Tag) ->
    receive
        stop -> ok;
        {slg_session_fence, Fencer, Ref, PlayerId} when is_pid(Fencer) ->
            Fencer ! {slg_session_fenced, Ref, self()},
            Parent ! {Tag, {slg_session_fenced, PlayerId}},
            delivery_receiver(Parent, Tag);
        Message ->
            Parent ! {Tag, Message},
            delivery_receiver(Parent, Tag)
    end.

-spec fence_barrier_receiver(pid()) -> no_return().
fence_barrier_receiver(Parent) ->
    receive
        {slg_session_fence, Fencer, Ref, _PlayerId} ->
            Parent ! {fence_waiting, self()},
            receive release_fence -> ok end,
            Fencer ! {slg_session_fenced, Ref, self()},
            fence_barrier_receiver(Parent);
        _Message -> fence_barrier_receiver(Parent)
    end.

-spec flush_delivery_messages() -> ok.
flush_delivery_messages() ->
    receive {slg_ws_delivery, _, _, _} -> flush_delivery_messages() after 0 -> ok end.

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

-spec collect_tagged_messages(atom(), [term()]) -> [term()].
collect_tagged_messages(Tag, Acc) ->
    receive
        {Tag, Value} -> collect_tagged_messages(Tag, [Value | Acc])
    after 20 -> lists:reverse(Acc)
    end.

-spec with_scheduler_client(fun(() -> term())) -> term().
with_scheduler_client(Fun) ->
    Owned = case whereis(slg_gateway_scheduler_client) of
        undefined ->
            {ok, StartedPid} = slg_gateway_scheduler_client:start_link(),
            unlink(StartedPid),
            {owned, StartedPid};
        ExistingPid -> {shared, ExistingPid}
    end,
    ok = slg_gateway_scheduler_client:reset_cache_for_eunit(),
    try Fun()
    after
        case Owned of
            {owned, OwnedPid} -> exit(OwnedPid, shutdown),
                wait_stopped(slg_gateway_scheduler_client, 500);
            {shared, _SharedPid} -> ok
        end
    end.

-spec view(non_neg_integer(), non_neg_integer()) -> map().
view(X, Y) -> #{world_id => 1, center_x => X, center_y => Y,
    min_x => X, min_y => Y, max_x => X, max_y => Y, tiles => [], buildings => []}.
