-module(slg_scheduler_app).
-behaviour(application).

-export([start/2, stop/1]).

-spec start(application:start_type(), term()) -> {ok, pid()} | {error, term()}.
start(_StartType, _StartArgs) ->
    ok = slg_scheduler_metrics:declare(),
    case slg_scheduler_sup:start_link() of
        {ok, SupPid} ->
            %% 服务成员只供 Gateway ACK 路由发现；MySQL delivery/player fence 仍决定权威结果。
            try slg_core_api:join_service(scheduler, SupPid) of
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
