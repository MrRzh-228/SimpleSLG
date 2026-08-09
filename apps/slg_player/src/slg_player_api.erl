-module(slg_player_api).

%% @doc 玩家领域公开 facade；当前阶段仅提供健康信息，后续命令不得绕过此边界调用内部 worker。

-export([health/0]).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_player}.
