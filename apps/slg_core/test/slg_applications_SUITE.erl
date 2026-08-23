-module(slg_applications_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([all_applications_start/1, public_health_facades/1, gateway_operational_routes/1,
    gateway_readiness_requires_scheduler/1, world_map_view/1,
    distributed_service_registry/1, distributed_typed_task_delivery/1,
    distributed_ws_delivery_admission/1, delivery_handler_loop/1]).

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
        gateway_readiness_requires_scheduler,
        world_map_view, distributed_service_registry, distributed_typed_task_delivery,
        distributed_ws_delivery_admission].

-spec init_per_suite(list()) -> list().
init_per_suite(Config) ->
    ok = ensure_loaded(slg_core),
    ok = ensure_loaded(slg_gateway),
    ok = ensure_loaded(slg_account),
    ok = ensure_loaded(slg_world),
    ok = application:set_env(slg_gateway, http_port, 0),
    ok = application:set_env(slg_core, game_config_file,
        filename:join([workspace_root(),
            "apps", "slg_core", "priv", "game.v1.json"])),
    ok = application:set_env(slg_account, bcrypt_log_rounds, 4),
    %% application smoke test 不启用真实 MySQL；显式使用确定性生成投影，不改变 production 默认值。
    ok = application:set_env(slg_world, bootstrap_mode, generated),
    {ok, _} = application:ensure_all_started(inets),
    Config.

-spec ensure_loaded(atom()) -> ok.
ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

-spec workspace_root() -> file:filename_all().
workspace_root() ->
    find_workspace_root(filename:dirname(code:which(?MODULE))).

-spec find_workspace_root(file:filename_all()) -> file:filename_all().
find_workspace_root(Directory) ->
    case filelib:is_regular(filename:join(Directory, "rebar.config")) of
        true -> Directory;
        false -> find_workspace_root(filename:dirname(Directory))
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
            slg_scheduler_ws_delivery_worker,
            slg_world_partition_sup,
            slg_world_bootstrap_sup,
            slg_world_bootstrap,
            slg_gateway_session_metrics,
            slg_gateway_scheduler_client,
            slg_gateway_auth_limiter,
            slg_gateway_delivery_admission,
            slg_gateway_world_request_sup,
            slg_gateway_world_dispatcher,
            slg_gateway_http
        ]
    ),
    ok = eventually(fun() ->
        maps:get(ready, slg_world_api:health(), false)
            andalso slg_world_partition_sup:partition_count() =:= 64
    end, 10000),
    true = lists:member(node(), slg_core_api:service_nodes(scheduler)),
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
    {200, _LiveHeaders, LiveBody} = get(Port, "/health/live"),
    #{<<"delivery_admission">> := #{<<"running">> := true,
        <<"per_connection_limit">> := PerConnectionLimit,
        <<"node_limit">> := NodeLimit}, <<"scheduler_nodes">> := SchedulerNodes} =
        json:decode(LiveBody),
    true = PerConnectionLimit > 0,
    true = NodeLimit >= PerConnectionLimit,
    true = SchedulerNodes >= 1,
    %% 测试配置禁用真实存储，因此 liveness 正常但 readiness 必须失败关闭。
    {503, _ReadyHeaders, ReadyBody} = get(Port, "/health/ready"),
    #{<<"world_nodes">> := WorldNodes, <<"world_ready">> := true,
        <<"scheduler_ready">> := false} = json:decode(ReadyBody),
    true = WorldNodes >= 1,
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

-spec gateway_readiness_requires_scheduler(list()) -> ok.
gateway_readiness_requires_scheduler(_Config) ->
    %% Keep the case independently focus-runnable as well as compatible with
    %% this suite's normal ordered topology initialization.
    lists:foreach(fun ensure_started/1, ?APPLICATIONS),
    ok = eventually(fun() ->
        lists:member(node(), slg_core_api:service_nodes(scheduler))
    end, 5000),
    {ok, Port} = slg_gateway_http:port(),
    ok = application:stop(slg_scheduler),
    try
        ok = eventually(fun() ->
            slg_core_api:service_nodes(scheduler) =:= []
        end, 5000),
        {503, _Headers, Body} = get(Port, "/health/ready"),
        #{<<"status">> := <<"not_ready">>, <<"scheduler_nodes">> := 0,
            <<"scheduler_ready">> := false,
            <<"delivery_admission">> := #{<<"running">> := true}} = json:decode(Body)
    after
        ok = ensure_started(slg_scheduler),
        ok = eventually(fun() ->
            lists:member(node(), slg_core_api:service_nodes(scheduler))
        end, 5000)
    end,
    ok.

-spec world_map_view(list()) -> ok.
world_map_view(_Config) ->
    {ok, #{min_x := 29, min_y := 29, max_x := 33, max_y := 33,
            tiles := Tiles}} = slg_world_api:get_map_view(1, 31, 31, 2),
    25 = length(Tiles),
    #{x := 29, y := 29} = hd(Tiles),
    #{x := 33, y := 33} = lists:last(Tiles),
    {ok, #{tiles := EdgeTiles}} = slg_world_api:get_map_view(1, 0, 0, 2),
    9 = length(EdgeTiles),
    {error, #{class := validation, code := invalid_coordinate, retryable := false}} =
        slg_world_api:get_map_view(1, 256, 0, 2),
    {error, #{class := validation, code := world_not_found, retryable := false}} =
        slg_world_api:get_map_view(2, 0, 0, 2),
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

%% scheduler 所在本节点必须能分别投递到 logic/world peer 的 typed handler；远端 PID
%% 不能经过仅支持本地 PID 的 is_process_alive/1，两个类型也不能互相消费。
distributed_typed_task_delivery(_Config) when node() =:= nonode@nohost ->
    {skip, "run CT with a distributed node"};
distributed_typed_task_delivery(_Config) ->
    ok = ensure_started(slg_core),
    {LogicPeer, LogicNode, LogicPid} = start_task_peer(logic, <<"city.building.complete.v1">>),
    {WorldPeer, WorldNode, WorldPid} = start_task_peer(world, <<"world.fort.complete.v1">>),
    {StandbyPeer, StandbyNode, StandbyPid} = start_task_peer(standby,
        <<"world.fort.complete.v1">>, {retry, not_owner}),
    try
        pong = net_adm:ping(LogicNode),
        pong = net_adm:ping(WorldNode),
        pong = net_adm:ping(StandbyNode),
        ok = eventually(fun() ->
            lists:member(LogicPid,
                slg_core_task_bus:members(<<"city.building.complete.v1">>)) andalso
            lists:member(WorldPid,
                slg_core_task_bus:members(<<"world.fort.complete.v1">>)) andalso
            lists:member(StandbyPid,
                slg_core_task_bus:members(<<"world.fort.complete.v1">>))
        end, 5000),
        {ok, LogicPid} = slg_core_task_bus:dispatch(#{task_id => <<"city-task">>,
            task_type => <<"city.building.complete.v1">>}, 1000),
        {ok, WorldPid} = slg_core_task_bus:dispatch(#{task_id => <<"world-task">>,
            task_type => <<"world.fort.complete.v1">>}, 1000),
        #{last_task := #{task_id := <<"city-task">>}} =
            erpc:call(LogicNode, gen_server, call, [LogicPid, last_task]),
        #{last_task := #{task_id := <<"world-task">>}} =
            erpc:call(WorldNode, gen_server, call, [WorldPid, last_task]),
        %% owner 接管后原 handler 明确拒绝 admission，同一 task 只能由新 owner ACK。
        ok = erpc:call(WorldNode, gen_server, call,
            [WorldPid, {set_response, {retry, not_owner}}]),
        ok = erpc:call(StandbyNode, gen_server, call,
            [StandbyPid, {set_response, accepted}]),
        {ok, StandbyPid} = slg_core_task_bus:dispatch(#{task_id => <<"world-takeover-task">>,
            task_type => <<"world.fort.complete.v1">>}, 1000),
        #{last_task := #{task_id := <<"world-takeover-task">>}} =
            erpc:call(StandbyNode, gen_server, call, [StandbyPid, last_task])
    after
        ok = peer:stop(LogicPeer), ok = peer:stop(WorldPeer), ok = peer:stop(StandbyPeer)
    end.

%% delivery bus 必须接受远端 PID，并仍以同步 admission 结果而非 mailbox send 作为投递结果。
-spec distributed_ws_delivery_admission(list()) -> ok | {skip, string()}.
distributed_ws_delivery_admission(_Config) when node() =:= nonode@nohost ->
    {skip, "run CT with a distributed node"};
distributed_ws_delivery_admission(_Config) ->
    ok = ensure_started(slg_core),
    Name = list_to_atom("slg_delivery_" ++
        integer_to_list(erlang:unique_integer([positive]))),
    Cookie = atom_to_list(erlang:get_cookie()),
    {ok, Peer, PeerNode} = peer:start_link(#{name => Name, connection => standard_io,
        args => ["-setcookie", Cookie]}),
    try
        ok = peer:call(Peer, code, add_paths, [code:get_path()]),
        {ok, _} = peer:call(Peer, application, ensure_all_started, [slg_core]),
        Handler = peer:call(Peer, erlang, spawn, [?MODULE, delivery_handler_loop, [accepted]]),
        ok = erpc:call(PeerNode, slg_core_delivery_bus, subscribe, [Handler]),
        ok = eventually(fun() -> lists:member(Handler, slg_core_delivery_bus:members()) end,
            5000),
        {ok, Handler} = slg_core_delivery_bus:dispatch(
            #{delivery_id => 9001, attempts => 1, player_id => 1}, 1000)
    after
        ok = peer:stop(Peer)
    end.

delivery_handler_loop(Response) ->
    receive
        {'$gen_call', From, {slg_ws_delivery, _Delivery}} ->
            gen_server:reply(From, Response),
            delivery_handler_loop(Response)
    end.

start_task_peer(Tag, TaskType) ->
    start_task_peer(Tag, TaskType, accepted).

start_task_peer(Tag, TaskType, Response) ->
    Name = list_to_atom("slg_task_" ++ atom_to_list(Tag) ++ "_" ++
        integer_to_list(erlang:unique_integer([positive]))),
    Cookie = atom_to_list(erlang:get_cookie()),
    {ok, Peer, PeerNode} = peer:start_link(#{name => Name, connection => standard_io,
        args => ["-setcookie", Cookie]}),
    ok = peer:call(Peer, code, add_paths, [code:get_path()]),
    {ok, _} = peer:call(Peer, application, ensure_all_started, [slg_core]),
    {ok, Handler} = peer:call(Peer, slg_core_test_task_handler, start_link,
        [TaskType, Tag, Response]),
    {Peer, PeerNode, Handler}.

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
