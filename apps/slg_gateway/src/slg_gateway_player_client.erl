-module(slg_gateway_player_client).

%% @doc Gateway 到玩家 facade 的分布式适配器。
%% rendezvous hashing 只选择首选 logic 节点；玩家进程注册表和 MySQL 恢复处理节点变化。

-export([attach_account/2, detach/2, snapshot/1, upgrade_building/2,
    player_nodes/0, route_node/2]).

-spec attach_account(pos_integer(), pid()) -> {ok, map()} | {error, map()}.
attach_account(AccountId, ConnectionPid) ->
    call(AccountId, attach_account, [AccountId, ConnectionPid]).

-spec detach(pos_integer(), pid()) -> ok.
detach(PlayerId, ConnectionPid) ->
    case route_node(PlayerId, player_nodes()) of
        %% 同节点 all-in-one 也走 erpc:cast，避免独立 Gateway release 形成 slg_player 静态依赖。
        {ok, Node} -> erpc:cast(Node, slg_player_api, detach, [PlayerId, ConnectionPid]);
        {error, _} -> ok
    end.

-spec snapshot(pos_integer()) -> {ok, map()} | {error, map()}.
snapshot(PlayerId) -> call(PlayerId, snapshot, [PlayerId]).

-spec upgrade_building(pos_integer(), map()) -> {ok, map()} | {error, map()}.
upgrade_building(PlayerId, Command) -> call(PlayerId, upgrade_building, [PlayerId, Command]).

-spec player_nodes() -> [node()].
player_nodes() -> slg_core_api:service_nodes(player).

-spec route_node(pos_integer(), [node()]) -> {ok, node()} | {error, unavailable}.
route_node(_Key, []) -> {error, unavailable};
route_node(Key, Nodes) ->
    {ok, element(2, lists:max([{erlang:phash2({Key, Node}, 16#100000000), Node}
        || Node <- lists:usort(Nodes)]))}.

-spec call(pos_integer(), atom(), [term()]) -> {ok, map()} | {error, map()}.
call(Key, Function, Args) ->
    Nodes = player_nodes(),
    case ordered_nodes(Key, Nodes) of
        [] -> unavailable();
        Ordered -> try_nodes(Ordered, Function, Args,
            max(100, slg_gateway_config:account_call_timeout_ms() div length(Ordered)))
    end.

-spec ordered_nodes(pos_integer(), [node()]) -> [node()].
ordered_nodes(Key, Nodes) ->
    [Node || {_Score, Node} <- lists:reverse(lists:sort(
        [{erlang:phash2({Key, Node}, 16#100000000), Node} || Node <- lists:usort(Nodes)]))].

-spec try_nodes([node()], atom(), [term()], pos_integer()) -> {ok, map()} | {error, map()}.
try_nodes([], _Function, _Args, _Timeout) -> unavailable();
try_nodes([Node | Rest], Function, Args, Timeout) ->
    try erpc:call(Node, slg_player_api, Function, Args, Timeout) of
        {ok, Value} when is_map(Value) -> {ok, Value};
        {error, #{class := not_owner, retryable := true}} when Rest =/= [] ->
            %% 路由缓存或 global 位置可能陈旧；保留同一请求并有界尝试其余 logic 节点。
            try_nodes(Rest, Function, Args, Timeout);
        {error, Error = #{class := _, code := _, retryable := _}} -> {error, Error};
        _ -> try_nodes(Rest, Function, Args, Timeout)
    catch
        _:_ -> try_nodes(Rest, Function, Args, Timeout)
    end.

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => retryable, code => player_service_unavailable,
    retryable => true}}.
