-module(slg_player_app).
-behaviour(application).

-export([start/2, stop/1]).

-spec start(application:start_type(), term()) -> {ok, pid()} | {error, term()}.
start(_StartType, _StartArgs) ->
    %% owner instance 在应用启动前初始化，所有受监督玩家 worker 共享同一节点实例身份。
    ok = slg_player_config:init_owner_instance_id(),
    %% 配置在任何租约写入前 fail-fast，避免错误的续租周期留下无主租约。
    _ = slg_player_config:lease_duration_seconds(),
    _ = slg_player_config:lease_renew_interval_ms(),
    case slg_player_sup:start_link() of
        {ok, SupPid} ->
            %% 玩家服务成员资格只是 rendezvous 路由输入，玩家快照和归属仍由 MySQL/受监督进程恢复。
            try slg_core_api:join_service(player, SupPid) of
                ok -> {ok, SupPid}
            catch
                Class:Reason ->
                    exit(SupPid, shutdown),
                    {error, {service_registration_failed, {Class, Reason}}}
            end;
        Error -> Error
    end.

-spec stop(term()) -> ok.
stop(_State) -> ok.
