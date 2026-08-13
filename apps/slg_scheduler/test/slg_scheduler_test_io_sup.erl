-module(slg_scheduler_test_io_sup).

-export([start_task/3]).

start_task(_OwnerPid, Ref, _Operation) ->
    Parent = application:get_env(slg_scheduler, task_io_test_parent, undefined),
    Pid = spawn(fun wait/0),
    Parent ! {scheduler_test_io_started, Ref, Pid},
    {ok, Pid}.

wait() -> receive stop -> ok end.
