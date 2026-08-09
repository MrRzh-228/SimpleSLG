-module(slg_account_api).

-export([health/0]).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_account}.
