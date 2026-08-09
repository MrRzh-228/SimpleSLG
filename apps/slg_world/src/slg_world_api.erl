-module(slg_world_api).

%% @doc 世界领域公开 facade；未来地图命令需携带稳定 Partition ID 与 lease epoch。

-export([health/0]).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_world}.
