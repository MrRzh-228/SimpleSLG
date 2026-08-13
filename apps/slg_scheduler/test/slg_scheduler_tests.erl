-module(slg_scheduler_tests).

-include_lib("eunit/include/eunit.hrl").

health_facade_is_safe_without_workers_test() ->
    Health = slg_scheduler_api:health(),
    ?assertEqual(slg_scheduler, maps:get(application, Health)),
    ?assertEqual(false, maps:get(running, maps:get(task_worker, Health))),
    ?assertEqual(false, maps:get(running, maps:get(outbox_worker, Health))).

task_bus_rejects_non_pid_test() ->
    ?assertEqual({error, invalid_subscriber}, slg_scheduler_api:subscribe_tasks(not_a_pid)),
    ?assertEqual({error, invalid_subscriber}, slg_scheduler_api:subscribe_events(not_a_pid)).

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

task_handler_loop(Parent, Tag) ->
    receive
        {'$gen_call', From, {slg_task_delivery, Task}} ->
            Parent ! {Tag, Task},
            gen_server:reply(From, accepted),
            task_handler_loop(Parent, Tag)
    end.
