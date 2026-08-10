-module(slg_account_app).
-behaviour(application).

-export([start/2, stop/1]).

-spec start(application:start_type(), term()) -> {ok, pid()} | {error, term()}.
start(_StartType, _StartArgs) ->
    case slg_account_sup:start_link() of
        {ok, SupPid} ->
            %% 以根 supervisor 作为 pg 成员，application 停止或崩溃时成员资格会自动清理。
            %% 该注册只用于 Gateway 发现账号服务，不保存玩家或会话权威状态。
            try slg_core_api:join_service(account, SupPid) of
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
