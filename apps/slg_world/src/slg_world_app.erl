-module(slg_world_app).
-behaviour(application).

-export([start/2, stop/1]).

-spec start(application:start_type(), term()) -> {ok, pid()} | {error, term()}.
start(_StartType, _StartArgs) ->
    case slg_world_sup:start_link() of
        {ok, SupPid} ->
            %% world 服务发现只表示节点可达；Partition 写归属将在第 10 周由 MySQL lease/epoch 决定。
            try slg_core_api:join_service(world, SupPid) of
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
