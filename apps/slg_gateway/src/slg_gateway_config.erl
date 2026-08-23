-module(slg_gateway_config).

%% @doc Gateway 网络、超时与背压配置。非法值回退到受限默认值，不把无界配置带入监听器。

-export([http_bind_ip/0, http_port/0, max_connections/0, auth_max_in_flight/0,
    account_call_timeout_ms/0, websocket_auth_timeout_ms/0,
    websocket_idle_timeout_ms/0, world_call_timeout_ms/0,
    world_readiness_timeout_ms/0, world_max_in_flight/0,
    scheduler_readiness_timeout_ms/0,
    delivery_ack_timeout_ms/0, delivery_per_connection_limit/0,
    delivery_node_limit/0, delivery_mailbox_limit/0]).

-spec http_bind_ip() -> inet:ip_address().
http_bind_ip() ->
    %% 直接启动默认只监听 loopback；容器必须通过 SLG_HTTP_BIND 显式选择通配地址。
    Default = application:get_env(slg_gateway, http_bind_ip, {127, 0, 0, 1}),
    case os:getenv("SLG_HTTP_BIND") of
        false -> valid_ip(Default, {127, 0, 0, 1});
        Text ->
            case inet:parse_address(Text) of
                {ok, Address} -> Address;
                {error, _} -> valid_ip(Default, {127, 0, 0, 1})
            end
    end.

-spec http_port() -> 0..65535.
http_port() -> integer_env("SLG_HTTP_PORT", http_port, 8080, 0, 65535).

-spec max_connections() -> pos_integer().
max_connections() -> integer_env("SLG_MAX_CONNECTIONS", max_connections, 4096, 1, 1000000).

-spec auth_max_in_flight() -> pos_integer().
auth_max_in_flight() -> integer_env("SLG_AUTH_MAX_IN_FLIGHT", auth_max_in_flight, 64, 1, 10000).

-spec account_call_timeout_ms() -> pos_integer().
account_call_timeout_ms() ->
    integer_env("SLG_ACCOUNT_CALL_TIMEOUT_MS", account_call_timeout_ms, 10000, 100, 60000).

-spec world_call_timeout_ms() -> pos_integer().
world_call_timeout_ms() ->
    integer_env("SLG_WORLD_CALL_TIMEOUT_MS", world_call_timeout_ms, 500, 50, 5000).

-spec world_readiness_timeout_ms() -> pos_integer().
world_readiness_timeout_ms() ->
    integer_env("SLG_WORLD_READINESS_TIMEOUT_MS", world_readiness_timeout_ms, 200, 25, 1000).

%% readiness 是负载均衡器高频探测路径，所有 scheduler 候选共享同一个短 deadline。
-spec scheduler_readiness_timeout_ms() -> pos_integer().
scheduler_readiness_timeout_ms() ->
    integer_env("SLG_SCHEDULER_READINESS_TIMEOUT_MS",
        scheduler_readiness_timeout_ms, 200, 25, 1000).

-spec world_max_in_flight() -> pos_integer().
world_max_in_flight() ->
    integer_env("SLG_WORLD_MAX_IN_FLIGHT", world_max_in_flight, 64, 1, 10000).

%% delivery 上限同时有编译期硬边界；环境变量只允许收紧，不能把 mailbox 变成无界队列。
-spec delivery_ack_timeout_ms() -> pos_integer().
delivery_ack_timeout_ms() ->
    integer_env("SLG_DELIVERY_ACK_TIMEOUT_MS", delivery_ack_timeout_ms, 1000, 100, 5000).

-spec delivery_per_connection_limit() -> 1..32.
delivery_per_connection_limit() ->
    integer_env("SLG_DELIVERY_PER_CONNECTION_LIMIT", delivery_per_connection_limit,
        32, 1, 32).

-spec delivery_node_limit() -> 1..64.
delivery_node_limit() ->
    integer_env("SLG_DELIVERY_NODE_LIMIT", delivery_node_limit, 64, 1, 64).

-spec delivery_mailbox_limit() -> 1..64.
delivery_mailbox_limit() ->
    integer_env("SLG_DELIVERY_MAILBOX_LIMIT", delivery_mailbox_limit, 64, 1, 64).

-spec websocket_auth_timeout_ms() -> pos_integer().
websocket_auth_timeout_ms() ->
    integer_env("SLG_WS_AUTH_TIMEOUT_MS", websocket_auth_timeout_ms, 5000, 1000, 30000).

-spec websocket_idle_timeout_ms() -> pos_integer().
websocket_idle_timeout_ms() ->
    integer_env("SLG_WS_IDLE_TIMEOUT_MS", websocket_idle_timeout_ms, 60000, 5000, 3600000).

-spec integer_env(string(), atom(), integer(), integer(), integer()) -> integer().
integer_env(Name, Key, Default, Min, Max) ->
    Value = case os:getenv(Name) of
        false -> application:get_env(slg_gateway, Key, Default);
        Text -> try list_to_integer(Text) catch error:badarg -> Default end
    end,
    case is_integer(Value) andalso Value >= Min andalso Value =< Max of
        true -> Value;
        false -> Default
    end.

-spec valid_ip(term(), inet:ip_address()) -> inet:ip_address().
valid_ip(Address, _Default) when is_tuple(Address),
        (tuple_size(Address) =:= 4 orelse tuple_size(Address) =:= 8) -> Address;
valid_ip(_Address, Default) -> Default.
