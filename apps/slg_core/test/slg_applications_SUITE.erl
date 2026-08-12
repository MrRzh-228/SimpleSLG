-module(slg_applications_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([all_applications_start/1, public_health_facades/1, gateway_operational_routes/1,
    distributed_service_registry/1]).

-define(APPLICATIONS, [
    slg_core,
    slg_protocol,
    slg_store,
    slg_account,
    slg_player,
    slg_world,
    slg_scheduler,
    slg_gateway
]).

-spec all() -> [atom()].
all() ->
    [all_applications_start, public_health_facades, gateway_operational_routes,
        distributed_service_registry].

-spec init_per_suite(list()) -> list().
init_per_suite(Config) ->
    ok = ensure_loaded(slg_gateway),
    ok = ensure_loaded(slg_account),
    ok = application:set_env(slg_gateway, http_port, 0),
    ok = application:set_env(slg_account, bcrypt_log_rounds, 4),
    {ok, _} = application:ensure_all_started(inets),
    Config.

-spec ensure_loaded(atom()) -> ok.
ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    lists:foreach(fun application:stop/1, lists:reverse(?APPLICATIONS)),
    _ = application:stop(inets),
    ok.

-spec all_applications_start(list()) -> ok.
all_applications_start(_Config) ->
    lists:foreach(fun ensure_started/1, ?APPLICATIONS),
    lists:foreach(
        fun assert_process_alive/1,
        [
            slg_core_cluster_probe_sup,
            slg_core_cluster,
            slg_account_password_server,
            slg_player_metrics,
            slg_player_session_sup,
            slg_scheduler_io_sup,
            slg_scheduler_task_worker,
            slg_scheduler_outbox_worker,
            slg_world_partition_sup,
            slg_gateway_session_metrics,
            slg_gateway_auth_limiter,
            slg_gateway_http
        ]
    ),
    ok.

-spec public_health_facades(list()) -> ok.
public_health_facades(_Config) ->
    Facades = [
        slg_core_api,
        slg_protocol_api,
        slg_store_api,
        slg_account_api,
        slg_player_api,
        slg_world_api,
        slg_scheduler_api,
        slg_gateway_api
    ],
    lists:foreach(
        fun(Facade) ->
            #{status := up} = Facade:health()
        end,
        Facades
    ),
    ok.

-spec gateway_operational_routes(list()) -> ok.
gateway_operational_routes(_Config) ->
    true = lists:member(node(), slg_gateway_account_client:logic_nodes()),
    {ok, Port} = slg_gateway_http:port(),
    {200, _LiveHeaders, _LiveBody} = get(Port, "/health/live"),
    %% 测试配置禁用真实存储，因此 liveness 正常但 readiness 必须失败关闭。
    {503, _ReadyHeaders, _ReadyBody} = get(Port, "/health/ready"),
    {200, MetricHeaders, _MetricBody} = get(Port, "/metrics"),
    true = lists:prefix("text/plain", header_value("content-type", MetricHeaders)),
    %% canonical 登录必须携带 command_id；路由存在且在进入 bcrypt 前返回稳定校验错误。
    {400, _LoginBody} = json_request(post, Port, "/v1/sessions",
        #{account_name => <<"player_01">>, password => <<"valid-password">>}),
    %% DELETE JSON body 是注销契约的一部分；存储禁用时应到达领域层并失败为 503，而非 404/405。
    {503, _LogoutBody} = json_request(delete, Port, "/v1/sessions/current", #{
        command_id => <<"logout-command-1">>, refresh_token => binary:copy(<<"r">>, 43)}),
    {503, _RegistrationHeaders, _RegistrationBody} = get(Port,
        "/v1/registrations/registration-test-id"),
    ok.

-spec distributed_service_registry(list()) -> ok | {skip, string()}.
distributed_service_registry(_Config) when node() =:= nonode@nohost ->
    {skip, "run CT with --sname and --setcookie to verify pg propagation"};
distributed_service_registry(_Config) ->
    Name = list_to_atom("slg_pg_peer_" ++
        integer_to_list(erlang:unique_integer([positive]))),
    Ebin = filename:join(code:lib_dir(slg_core), "ebin"),
    Cookie = atom_to_list(erlang:get_cookie()),
    {ok, Peer, PeerNode} = peer:start_link(#{name => Name,
        args => ["-setcookie", Cookie, "-pa", Ebin], wait_boot => 10000}),
    try
        {ok, _} = erpc:call(PeerNode, application, ensure_all_started, [slg_core]),
        RemoteSup = erpc:call(PeerNode, erlang, whereis, [slg_core_sup]),
        ok = erpc:call(PeerNode, slg_core_api, join_service,
            [slg_distributed_test_service, RemoteSup]),
        ok = eventually(fun() ->
            lists:member(PeerNode,
                slg_core_api:service_nodes(slg_distributed_test_service))
        end, 5000)
    after
        ok = peer:stop(Peer)
    end,
    ok = eventually(fun() ->
        not lists:member(PeerNode,
            slg_core_api:service_nodes(slg_distributed_test_service))
    end, 5000).

-spec get(inet:port_number(), string()) -> {integer(), list(), binary()}.
get(Port, Path) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_Version, Status, _Reason}, Headers, Body}} =
        httpc:request(get, {Url, []}, [{timeout, 5000}], [{body_format, binary}]),
    {Status, Headers, Body}.

-spec json_request(post | delete, inet:port_number(), string(), map()) -> {integer(), binary()}.
json_request(Method, Port, Path, Data) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    Request = {Url, [], "application/json", iolist_to_binary(json:encode(Data))},
    {ok, {{_Version, Status, _Reason}, _Headers, Body}} =
        httpc:request(Method, Request, [{timeout, 5000}], [{body_format, binary}]),
    {Status, Body}.

-spec header_value(string(), list()) -> string().
header_value(Name, Headers) -> proplists:get_value(Name, Headers, "").

-spec eventually(fun(() -> boolean()), non_neg_integer()) -> ok | no_return().
eventually(Predicate, Remaining) when Remaining =< 0 ->
    ct:fail({eventually_timeout, Predicate()});
eventually(Predicate, Remaining) ->
    case Predicate() of
        true -> ok;
        false ->
            receive after 50 -> eventually(Predicate, Remaining - 50) end
    end.

-spec ensure_started(atom()) -> ok.
ensure_started(App) ->
    case application:ensure_all_started(App) of
        {ok, _} -> ok;
        {error, Reason} -> ct:fail({cannot_start_application, App, Reason})
    end.

-spec assert_process_alive(atom()) -> ok.
assert_process_alive(Name) ->
    case whereis(Name) of
        Pid when is_pid(Pid) ->
            true = is_process_alive(Pid),
            ok;
        undefined ->
            ct:fail({supervised_process_not_started, Name})
    end.
