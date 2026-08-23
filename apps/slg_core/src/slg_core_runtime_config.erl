-module(slg_core_runtime_config).

%% @doc 生产 release 的最后一道 fail-closed 配置门。Secret 文件由容器入口读取；
%% 本模块只验证已导出的变量，并且错误中永不包含值。

-export([validate/0]).

-ifdef(TEST).
-export([required_secrets/1, validate_secret/1, expected_mysql_user/1]).
-endif.

-type role() :: gateway | logic | world | scheduler | migrate | all.

-spec validate() -> ok | {error, term()}.
validate() ->
    case os:getenv("SLG_RUNTIME_MODE") of
        "production" -> validate_production();
        _ -> ok
    end.

-spec validate_production() -> ok | {error, term()}.
validate_production() ->
    case parse_role(os:getenv("SLG_ROLE")) of
        {ok, Role} ->
            case validate_mysql_user(Role) of
                ok -> validate_required(required_secrets(Role));
                Error -> Error
            end;
        error -> {error, {invalid_production_role, "SLG_ROLE"}}
    end.

-spec parse_role(string() | false) -> {ok, role()} | error.
parse_role("gateway") -> {ok, gateway};
parse_role("logic") -> {ok, logic};
parse_role("world") -> {ok, world};
parse_role("scheduler") -> {ok, scheduler};
parse_role("migrate") -> {ok, migrate};
parse_role("all") -> {ok, all};
parse_role(_) -> error.

-spec required_secrets(role()) -> [string()].
required_secrets(gateway) -> [];
required_secrets(logic) -> ["SLG_MYSQL_PASSWORD", "SLG_REDIS_PASSWORD", "SLG_JWT_SECRET"];
required_secrets(world) -> ["SLG_MYSQL_PASSWORD", "SLG_REDIS_PASSWORD"];
required_secrets(scheduler) -> ["SLG_MYSQL_PASSWORD", "SLG_REDIS_PASSWORD"];
required_secrets(migrate) -> ["SLG_MYSQL_PASSWORD"];
required_secrets(all) -> ["SLG_MYSQL_PASSWORD", "SLG_REDIS_PASSWORD", "SLG_JWT_SECRET"].

-spec expected_mysql_user(role()) -> none | string().
expected_mysql_user(gateway) -> none;
expected_mysql_user(migrate) -> "slg_migrate";
expected_mysql_user(_) -> "slg_app".

-spec validate_mysql_user(role()) -> ok | {error, term()}.
validate_mysql_user(Role) ->
    case expected_mysql_user(Role) of
        none -> ok;
        Expected ->
            case os:getenv("SLG_MYSQL_USER") of
                Expected -> ok;
                _ -> {error, {invalid_production_config, "SLG_MYSQL_USER"}}
            end
    end.

-spec validate_required([string()]) -> ok | {error, term()}.
validate_required([]) -> ok;
validate_required([Name | Rest]) ->
    case os:getenv(Name) of
        false -> {error, {invalid_production_secret, Name, missing}};
        Value ->
            case validate_secret(Value) of
                ok -> validate_required(Rest);
                {error, Reason} -> {error, {invalid_production_secret, Name, Reason}}
            end
    end.

-spec validate_secret(string()) -> ok | {error, weak | placeholder}.
validate_secret(Value) when is_list(Value) ->
    Lower = string:lowercase(Value),
    case length(Value) >= 32 of
        false -> {error, weak};
        true ->
            case lists:any(fun(Marker) -> string:find(Lower, Marker) =/= nomatch end,
                    ["replace-", "development", "changeme", "password"]) of
                true -> {error, placeholder};
                false -> ok
            end
    end.
