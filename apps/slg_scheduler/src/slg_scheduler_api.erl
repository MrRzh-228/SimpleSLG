-module(slg_scheduler_api).

-export([health/0]).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_scheduler}.
