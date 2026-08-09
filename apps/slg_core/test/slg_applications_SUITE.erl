-module(slg_applications_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([all_applications_start/1, public_health_facades/1]).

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
    [all_applications_start, public_health_facades].

-spec init_per_suite(list()) -> list().
init_per_suite(Config) ->
    ok = ensure_loaded(slg_gateway),
    ok = ensure_loaded(slg_account),
    ok = application:set_env(slg_gateway, http_port, 0),
    ok = application:set_env(slg_account, bcrypt_log_rounds, 4),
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
            slg_player_session_sup,
            slg_world_partition_sup,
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
