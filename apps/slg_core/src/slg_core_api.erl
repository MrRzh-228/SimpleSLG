-module(slg_core_api).

%% @doc 所有 application 健康 facade 的公共节点摘要；connected_nodes 只是临时通信视图。

-export([health/0, utc_seconds/0, join_service/2, leave_service/2, service_nodes/1]).

-type health() :: #{
    status := up,
    node := node(),
    connected_nodes := [node()],
    otp_release := string(),
    task_bus := map()
}.

-export_type([health/0]).

-spec health() -> health().
health() ->
    #{
        status => up,
        node => node(),
        connected_nodes => nodes(),
        otp_release => erlang:system_info(otp_release),
        task_bus => slg_core_task_bus:health()
    }.

%% @doc 返回可替换 clock 提供的 UTC Unix 秒；领域代码不得直接依赖客户端时间。
-spec utc_seconds() -> non_neg_integer().
utc_seconds() -> slg_core_clock:utc_seconds().

%% @doc 将受监督进程注册为临时服务成员。
%% pg 成员资格跟随进程生命周期自动清理，只用于路由发现，不承担业务归属权威。
-spec join_service(atom(), pid()) -> ok.
join_service(Service, Pid) when is_atom(Service), is_pid(Pid) ->
    pg:join(slg_core_pg, service_group(Service), Pid).

-spec leave_service(atom(), pid()) -> ok | {error, term()}.
leave_service(Service, Pid) when is_atom(Service), is_pid(Pid) ->
    pg:leave(slg_core_pg, service_group(Service), Pid).

%% @doc 返回当前 pg 视图中的服务节点；结果是可重建路由投影，调用失败时安全降级为空。
-spec service_nodes(atom()) -> [node()].
service_nodes(Service) when is_atom(Service) ->
    try
        lists:usort([node(Pid) || Pid <- pg:get_members(slg_core_pg, service_group(Service))])
    catch
        _:_ -> []
    end.

-spec service_group(atom()) -> {slg_service, atom()}.
service_group(Service) -> {slg_service, Service}.
