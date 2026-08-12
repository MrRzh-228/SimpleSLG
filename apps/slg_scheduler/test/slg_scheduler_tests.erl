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
