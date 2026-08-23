-module(slg_gateway_world_request).

%% @doc 受监督的短生命周期 world 查询。远端 failover 只在此进程阻塞；总超时由
%% world client 限制。调用方已退出时丢弃结果，temporary child 随后正常结束，避免泄漏。
-export([start_link/3, init/3]).

-spec start_link(pid(), binary(), term()) -> {ok, pid()} | {error, term()}.
start_link(ReplyTo, RequestId, Args) ->
    proc_lib:start_link(?MODULE, init, [ReplyTo, RequestId, Args]).

-spec init(pid(), binary(), [term()]) -> no_return().
init(ReplyTo, RequestId, Args) ->
    proc_lib:init_ack({ok, self()}),
    Result = try execute(client_module(), Args) of
        Value -> Value
    catch
        _:_ -> {error, #{class => retryable, code => world_service_unavailable,
            retryable => true}}
    end,
    case is_process_alive(ReplyTo) of
        true -> ReplyTo ! {world_view_result, RequestId, Result}, ok;
        false -> ok
    end,
    exit(normal).

-spec execute(module(), term()) -> term().
execute(Module, {get_map_view, Args}) -> apply(Module, get_map_view, Args);
execute(Module, {start_world_build, [PlayerId, Command]}) ->
    Module:start_world_build(PlayerId, Command);
execute(Module, {start_march, [PlayerId, Command]}) ->
    Module:start_march(PlayerId, Command);
execute(Module, {get_world_building_status, [PlayerId, BuildingId]}) ->
    Module:get_world_building_status(PlayerId, BuildingId);
execute(Module, {get_march_status, [PlayerId, MarchId]}) ->
    Module:get_march_status(PlayerId, MarchId);
execute(Module, {get_task_status, [PlayerId, TaskId]}) ->
    Module:get_task_status(PlayerId, TaskId);
%% 保留旧 list seam，避免测试/滚动升级中的本地调用与新 worker 不兼容。
execute(Module, Args) when is_list(Args) -> apply(Module, get_map_view, Args).

-spec client_module() -> module().
client_module() ->
    application:get_env(slg_gateway, world_client_module, slg_gateway_world_client).
