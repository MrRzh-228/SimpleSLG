-module(slg_gateway_api).

%% @doc Gateway 稳定 facade；健康信息只聚合受监督组件和当前临时集群视图。

-export([health/0]).

-spec health() -> map().
health() ->
    (slg_core_api:health())#{application => slg_gateway,
        listener => slg_gateway_http:port(),
        auth_admission => slg_gateway_auth_limiter:health(),
        logic_nodes => length(slg_gateway_account_client:logic_nodes())}.
