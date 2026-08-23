-module(slg_scheduler_tests).

-include_lib("eunit/include/eunit.hrl").

health_facade_is_safe_without_workers_test() ->
    Health = slg_scheduler_api:health(),
    ?assertEqual(slg_scheduler, maps:get(application, Health)),
    ?assertEqual(false, maps:get(running, maps:get(task_worker, Health))),
    ?assertEqual(false, maps:get(running, maps:get(outbox_worker, Health))),
    ?assertEqual(false, maps:get(running, maps:get(delivery_worker, Health))).

readiness_requires_delivery_worker_and_store_test() ->
    ?assertEqual(#{ready => true, delivery_worker_ready => true,
            delivery_store_ready => true},
        slg_scheduler_api:readiness_from_health(#{
            delivery_worker => #{running => true}, delivery_store => #{pending => 0}})),
    ?assertMatch(#{ready := false, delivery_worker_ready := false,
            delivery_store_ready := true},
        slg_scheduler_api:readiness_from_health(#{
            delivery_worker => #{running => false}, delivery_store => #{pending => 0}})),
    ?assertMatch(#{ready := false, delivery_worker_ready := true,
            delivery_store_ready := false},
        slg_scheduler_api:readiness_from_health(#{
            delivery_worker => #{running => true},
            delivery_store => {error, #{code => store_unavailable}}})).

readiness_accepts_only_successful_cheap_store_probe_test() ->
    ?assertMatch(#{ready := true, delivery_store_ready := true},
        slg_scheduler_api:readiness_from_dependencies(#{running => true},
            {ok, [<<"1">>], [[1]]})),
    ?assertMatch(#{ready := false, delivery_store_ready := false},
        slg_scheduler_api:readiness_from_dependencies(#{running => true},
            {error, #{code => store_busy}})),
    ?assertMatch(#{ready := false, delivery_worker_ready := false},
        slg_scheduler_api:readiness_from_dependencies(#{running => false},
            {ok, [<<"1">>], [[1]]})).

readiness_reserves_remote_return_budget_test() ->
    ?assertEqual(175, slg_scheduler_api:readiness_store_timeout_for_test(200)),
    ?assertEqual(1, slg_scheduler_api:readiness_store_timeout_for_test(10)).

task_bus_rejects_non_pid_test() ->
    ?assertEqual({error, invalid_subscriber}, slg_scheduler_api:subscribe_tasks(not_a_pid)),
    ?assertEqual({error, invalid_subscriber}, slg_scheduler_api:subscribe_events(not_a_pid)),
    ?assertEqual({error, invalid_subscriber},
        slg_scheduler_bus:subscribe_deliveries(not_a_pid)).

outbox_targeting_and_legacy_semantics_test() ->
    Parent = self(), OwnerId = <<"outbox-owner">>,
    Events = [#{event_id => <<"targeted">>, recipient_player_id => 7,
            event_type => <<"march.started.v1">>},
        #{event_id => <<"legacy">>, recipient_player_id => null,
            event_type => <<"account.registered">>},
        #{event_id => <<"unsupported">>, recipient_player_id => 7,
            event_type => <<"player.created">>},
        #{event_id => <<"temporary">>, recipient_player_id => 7,
            event_type => <<"tile.changed.v1">>},
        #{event_id => <<"stale">>, recipient_player_id => 7,
            event_type => <<"task.changed.v1">>}],
    Adapter = #{
        project => fun(<<"stale">>, _Owner) ->
                {error, #{code => outbox_claim_expired}};
            (<<"temporary">>, _Owner) ->
                {error, #{code => ws_delivery_project_failed}};
            (EventId, Owner) -> Parent ! {projected, EventId, Owner},
                {ok, #{delivery_id => 1}}
        end,
        publish => fun(Event) -> Parent ! {legacy, Event}, {ok, self()} end,
        retry => fun(EventId, Owner, Reason) ->
            Parent ! {outbox_retry, EventId, Owner, Reason},
            case EventId of <<"temporary">> -> {ok, pending}; _ -> {ok, failed} end
        end},
    Summary = slg_scheduler_outbox_job:process_events_for_test(Events, OwnerId,
        outbox_summary(length(Events)), 500, Adapter),
    ?assertEqual(1, maps:get(projected, Summary)),
    ?assertEqual(1, maps:get(delivered, Summary)),
    ?assertEqual(1, maps:get(failed, Summary)),
    ?assertEqual(1, maps:get(retried, Summary)),
    ?assertEqual(1, maps:get(fenced, Summary)),
    receive {projected, <<"targeted">>, OwnerId} -> ok after 100 -> ?assert(false) end,
    receive {legacy, #{event_id := <<"legacy">>, outbox_owner_id := OwnerId}} -> ok
        after 100 -> ?assert(false) end,
    receive {outbox_retry, <<"unsupported">>, OwnerId,
            {unsupported_ws_event_type, <<"player.created">>}} -> ok
        after 100 -> ?assert(false) end,
    receive {outbox_retry, <<"temporary">>, OwnerId,
            {ws_projection_failed, ws_delivery_project_failed}} -> ok
        after 100 -> ?assert(false) end.

outbox_cycle_stops_at_shared_deadline_test() ->
    Parent = self(), OwnerId = <<"deadline-owner">>,
    Adapter = #{project => fun(EventId, _Owner) -> Parent ! {unexpected_project, EventId},
            {ok, #{}} end,
        publish => fun(_Event) -> {error, no_subscribers} end,
        retry => fun(_EventId, _Owner, _Reason) -> {ok, pending} end},
    Summary = slg_scheduler_outbox_job:process_events_for_test(
        [#{event_id => <<"not-run">>, recipient_player_id => 1,
            event_type => <<"task.changed.v1">>}], OwnerId, outbox_summary(1), 1, Adapter),
    ?assertEqual(true, maps:get(deadline_exhausted, Summary)),
    receive {unexpected_project, _} -> ?assert(false) after 0 -> ok end.

delivery_admission_never_acks_and_releases_failures_test() ->
    Parent = self(), OwnerId = <<"delivery-owner">>,
    Deliveries = [#{delivery_id => 1}, #{delivery_id => 2}, #{delivery_id => 3}],
    Adapter = #{dispatch => fun(#{delivery_id := 1}, Budget) ->
                Parent ! {admitted, Budget}, {ok, self()};
            (#{delivery_id := Id}, _Budget) -> {error, {busy, Id}}
        end,
        release => fun(2, Owner, Reason) -> Parent ! {released, 2, Owner, Reason},
                {ok, pending};
            (3, _Owner, _Reason) -> {error, #{code => ws_delivery_claim_expired}}
        end},
    Summary = slg_scheduler_ws_delivery_job:process_deliveries_for_test(Deliveries, OwnerId,
        delivery_summary(length(Deliveries)), 500, Adapter),
    ?assertEqual(1, maps:get(accepted, Summary)),
    ?assertEqual(1, maps:get(released, Summary)),
    ?assertEqual(1, maps:get(fenced, Summary)),
    ?assertEqual(0, maps:get(acknowledged, Summary)),
    receive {admitted, Budget} -> ?assert(Budget > 0 andalso Budget < 500)
        after 100 -> ?assert(false) end,
    receive {released, 2, OwnerId, {delivery_not_accepted, {busy, 2}}} -> ok
        after 100 -> ?assert(false) end.

delivery_cycle_stops_at_shared_deadline_test() ->
    Parent = self(),
    Adapter = #{dispatch => fun(_Delivery, _Budget) -> Parent ! unexpected_dispatch,
            {ok, self()} end,
        release => fun(_Id, _Owner, _Reason) -> {ok, pending} end},
    Summary = slg_scheduler_ws_delivery_job:process_deliveries_for_test(
        [#{delivery_id => 1}], <<"owner">>, delivery_summary(1), 1, Adapter),
    ?assertEqual(true, maps:get(deadline_exhausted, Summary)),
    receive unexpected_dispatch -> ?assert(false) after 0 -> ok end.

permanent_delivery_encoding_is_fenced_failed_test() ->
    Parent = self(), OwnerId = <<"permanent-owner">>,
    Adapter = #{dispatch => fun(_Delivery, _Budget) ->
            {error, {permanent, invalid_event_payload}} end,
        release => fun(_Id, _Owner, _Reason) -> Parent ! unexpected_release,
            {ok, pending} end,
        fail => fun(Id, Owner, Reason) -> Parent ! {failed, Id, Owner, Reason},
            {ok, failed} end},
    Summary = slg_scheduler_ws_delivery_job:process_deliveries_for_test(
        [#{delivery_id => 7}], OwnerId, delivery_summary(1), 500, Adapter),
    ?assertEqual(1, maps:get(failed, Summary)),
    ?assertEqual(0, maps:get(released, Summary)),
    receive {failed, 7, OwnerId,
            {permanent_delivery_encoding, invalid_event_payload}} -> ok
    after 100 -> ?assert(false)
    end,
    receive unexpected_release -> ?assert(false) after 0 -> ok end.

mysql_candidates_win_a_bounded_slot_test() ->
    %% Redis 有候选时也必须给 MySQL 权威扫描机会；下一轮再翻转优先级。
    ?assertEqual([<<"mysql">>],
        slg_scheduler_task_job:merge_candidates([<<"redis">>], [<<"mysql">>], 1, true)),
    ?assertEqual([<<"redis">>],
        slg_scheduler_task_job:merge_candidates([<<"redis">>], [<<"mysql">>], 1, false)).

typed_task_bus_routes_only_to_matching_handler_test() ->
    Pg = case whereis(slg_core_pg) of
        undefined ->
            {ok, StartedPid} = pg:start_link(slg_core_pg),
            unlink(StartedPid),
            {owned, StartedPid};
        ExistingPid -> {shared, ExistingPid}
    end,
    Parent = self(),
    City = spawn(fun() -> task_handler_loop(Parent, city) end),
    World = spawn(fun() -> task_handler_loop(Parent, world) end),
    try
        ok = slg_scheduler_api:subscribe_tasks(<<"city.building.complete.v1">>, City),
        ok = slg_scheduler_api:subscribe_tasks(<<"world.fort.complete.v1">>, World),
        {ok, World} = slg_scheduler_bus:dispatch_task(#{task_id => <<"task-world">>,
            task_type => <<"world.fort.complete.v1">>}),
        receive {world, #{task_id := <<"task-world">>}} -> ok
        after 100 -> ?assert(false)
        end,
        receive {city, _} -> ?assert(false) after 0 -> ok end
    after
        exit(City, kill), exit(World, kill),
        case Pg of {owned, OwnedPid} -> exit(OwnedPid, shutdown); {shared, _} -> ok end
    end.

claimed_task_retries_within_cycle_budget_test() ->
    Parent = self(), TaskId = <<"claimed-timeout-task">>, OwnerId = <<"scheduler-owner">>,
    Adapter = #{
        claim => fun(TaskId0, OwnerId0, _Lease) ->
            Parent ! {claimed, TaskId0, OwnerId0},
            {ok, #{task_id => TaskId0, task_type => <<"world.fort.complete.v1">>,
                attempts => 1}}
        end,
        dispatch => fun(_Task, Budget) -> Parent ! {dispatch_budget, Budget}, {error, timeout} end,
        retry => fun(TaskId0, OwnerId0, Reason) ->
            Parent ! {retried, TaskId0, OwnerId0, Reason}, {ok, pending}
        end,
        remove_index => fun(_TaskId) -> ok end,
        task_state => fun(_TaskId) -> {ok, #{deadline => 1}} end,
        index_add => fun(_TaskId, _Deadline) -> ok end},
    Summary = slg_scheduler_task_job:process_candidates_for_test([TaskId], OwnerId,
        #{claimed => 0, dispatched => 0, retried => 0}, 200, Adapter),
    ?assertEqual(1, maps:get(retried, Summary)),
    receive {claimed, TaskId, OwnerId} -> ok after 100 -> ?assert(false) end,
    receive {dispatch_budget, Budget} -> ?assert(Budget > 0 andalso Budget < 200)
        after 100 -> ?assert(false) end,
    receive {retried, TaskId, OwnerId, {task_not_accepted, timeout}} -> ok
        after 100 -> ?assert(false) end.

task_cycle_timeout_releases_busy_test() ->
    ?assertEqual(undefined, whereis(slg_scheduler_task_worker)),
    ok = application:set_env(slg_scheduler, task_io_sup_module, slg_scheduler_test_io_sup),
    ok = application:set_env(slg_scheduler, task_io_test_parent, self()),
    ok = application:set_env(slg_scheduler, poll_interval_ms, 100),
    ok = application:set_env(slg_scheduler, task_cycle_timeout_ms, 40),
    ok = application:set_env(slg_scheduler, task_lease_seconds, 1),
    try
        {ok, Worker} = slg_scheduler_task_worker:start_link(), unlink(Worker),
        {FirstRef, FirstIo} = receive {scheduler_test_io_started, Ref1, Io1} -> {Ref1, Io1}
            after 500 -> error(first_cycle_not_started) end,
        FirstMonitor = erlang:monitor(process, FirstIo),
        receive {'DOWN', FirstMonitor, process, FirstIo, shutdown} -> ok
            after 500 -> error(first_cycle_not_stopped) end,
        #{cycle_in_progress := false,
            last_result := #{error := scheduler_cycle_timeout}} =
            slg_scheduler_task_worker:health(),
        Worker ! tick,
        receive
            {scheduler_test_io_started, Ref2, SecondIo} when Ref2 =/= FirstRef ->
                exit(SecondIo, shutdown)
        after 500 -> error(second_cycle_not_started)
        end
    after
        case whereis(slg_scheduler_task_worker) of
            Pid when is_pid(Pid) -> exit(Pid, shutdown);
            undefined -> ok
        end,
        application:unset_env(slg_scheduler, task_io_sup_module),
        application:unset_env(slg_scheduler, task_io_test_parent),
        application:unset_env(slg_scheduler, poll_interval_ms),
        application:unset_env(slg_scheduler, task_cycle_timeout_ms),
        application:unset_env(slg_scheduler, task_lease_seconds)
    end.

outbox_and_delivery_watchdogs_release_busy_test() ->
    watchdog_releases_worker(slg_scheduler_outbox_worker, outbox_io_sup_module,
        outbox_cycle_timeout_ms, outbox_lease_seconds, scheduler_outbox_timeout),
    watchdog_releases_worker(slg_scheduler_ws_delivery_worker, delivery_io_sup_module,
        delivery_cycle_timeout_ms, delivery_lease_seconds, scheduler_delivery_timeout).

watchdog_releases_worker(WorkerModule, IoSupKey, TimeoutKey, LeaseKey, Tag) ->
    ?assertEqual(undefined, whereis(WorkerModule)),
    ok = application:set_env(slg_scheduler, IoSupKey, slg_scheduler_test_io_sup),
    ok = application:set_env(slg_scheduler, task_io_test_parent, self()),
    ok = application:set_env(slg_scheduler, poll_interval_ms, 100),
    ok = application:set_env(slg_scheduler, TimeoutKey, 40),
    ok = application:set_env(slg_scheduler, LeaseKey, 1),
    try
        {ok, Worker} = WorkerModule:start_link(), unlink(Worker),
        {FirstRef, FirstIo} = receive
            {scheduler_test_io_started, Ref1, Io1} -> {Ref1, Io1}
        after 500 -> error({cycle_not_started, Tag})
        end,
        ?assertEqual({error, busy}, WorkerModule:run_once()),
        FirstMonitor = erlang:monitor(process, FirstIo),
        receive {'DOWN', FirstMonitor, process, FirstIo, shutdown} -> ok
        after 500 -> error({cycle_not_stopped, Tag})
        end,
        #{cycle_in_progress := false,
            last_result := #{error := scheduler_cycle_timeout}} = WorkerModule:health(),
        Worker ! tick,
        receive
            {scheduler_test_io_started, Ref2, SecondIo} when Ref2 =/= FirstRef ->
                exit(SecondIo, shutdown)
        after 500 -> error({second_cycle_not_started, Tag})
        end
    after
        case whereis(WorkerModule) of
            Pid when is_pid(Pid) -> exit(Pid, shutdown);
            undefined -> ok
        end,
        application:unset_env(slg_scheduler, IoSupKey),
        application:unset_env(slg_scheduler, task_io_test_parent),
        application:unset_env(slg_scheduler, poll_interval_ms),
        application:unset_env(slg_scheduler, TimeoutKey),
        application:unset_env(slg_scheduler, LeaseKey)
    end.

outbox_summary(Claimed) -> #{claimed => Claimed, projected => 0, delivered => 0,
    deferred => 0, retried => 0, failed => 0, fenced => 0}.

delivery_summary(Claimed) -> #{claimed => Claimed, accepted => 0, released => 0,
    acknowledged => 0, failed => 0, fenced => 0, deferred => 0}.

task_handler_loop(Parent, Tag) ->
    receive
        {'$gen_call', From, {slg_task_delivery, Task}} ->
            Parent ! {Tag, Task},
            gen_server:reply(From, accepted),
            task_handler_loop(Parent, Tag)
    end.
