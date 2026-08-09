-module(slg_scheduler_api).

%% @doc 调度领域公开 facade；未来只暴露持久任务提交/查询，不泄露内部 timer 或 worker PID。

-export([health/0]).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_scheduler}.
