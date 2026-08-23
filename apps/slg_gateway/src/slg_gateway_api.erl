-module(slg_gateway_api).

%% @doc Gateway 稳定 facade；健康信息只聚合受监督组件和当前临时集群视图。

-export([health/0, register_session/2, current_session/3, unregister_session/3,
    acknowledge_deliveries/3]).

-spec health() -> map().
health() ->
    (slg_core_api:health())#{application => slg_gateway,
        listener => slg_gateway_http:port(),
        auth_admission => slg_gateway_auth_limiter:health(),
        delivery_admission => delivery_health(),
        logic_nodes => length(slg_gateway_account_client:logic_nodes())}.

%% @doc 注册当前认证连接并返回稳定 incarnation；PID 与 incarnation 仅在 Gateway 节点内存活。
-spec register_session(pos_integer(), pid()) -> {ok, binary()} | {error, term()}.
register_session(PlayerId, Pid) ->
    slg_gateway_delivery_admission:register_session(PlayerId, Pid).

%% @doc Authenticated websocket commands fail closed unless both the local
%% registry incarnation and the cluster-wide player owner still match.
-spec current_session(pos_integer(), pid(), binary()) -> boolean().
current_session(PlayerId, Pid, Incarnation) ->
    try slg_gateway_delivery_admission:current_session(PlayerId, Pid, Incarnation)
    catch _:_ -> false
    end.

-spec unregister_session(pos_integer(), pid(), binary()) -> ok.
unregister_session(PlayerId, Pid, Incarnation) ->
    slg_gateway_delivery_admission:unregister_session(PlayerId, Pid, Incarnation).

%% @doc MySQL ACK 成功后才释放匹配 incarnation 的节点内 credit；stale connection 不能
%% 清除顶号后新连接的 pending 集合。
-spec acknowledge_deliveries(pos_integer(), binary(), [pos_integer()]) -> ok.
acknowledge_deliveries(PlayerId, Incarnation, DeliveryIds) ->
    slg_gateway_delivery_admission:acknowledge(PlayerId, Incarnation, DeliveryIds).

-spec delivery_health() -> map().
delivery_health() ->
    try slg_gateway_delivery_admission:health()
    catch _:_ -> #{running => false, sessions => 0, outstanding => 0}
    end.
