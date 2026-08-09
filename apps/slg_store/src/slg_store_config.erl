-module(slg_store_config).

%% @doc 集中读取并约束存储配置，避免无界连接池、超时或非法端口进入运行时。

-export([enabled/0, mysql_pool_size/0, redis_pool_size/0, query_timeout/0,
    connect_timeout/0, reconnect_interval/0, mysql_options/0, redis_options/0]).

-define(MAX_POOL_SIZE, 64).

-spec enabled() -> boolean().
enabled() -> env_boolean("SLG_STORE_ENABLED", application_env(enabled, false)).

-spec mysql_pool_size() -> pos_integer().
mysql_pool_size() -> bounded_positive_env("SLG_MYSQL_POOL_SIZE", mysql_pool_size, 4, ?MAX_POOL_SIZE).

-spec redis_pool_size() -> pos_integer().
redis_pool_size() -> bounded_positive_env("SLG_REDIS_POOL_SIZE", redis_pool_size, 2, ?MAX_POOL_SIZE).

-spec query_timeout() -> pos_integer().
query_timeout() -> bounded_positive_env("SLG_STORE_QUERY_TIMEOUT_MS", query_timeout_ms, 5000, 60000).

-spec connect_timeout() -> pos_integer().
connect_timeout() -> bounded_positive_env("SLG_STORE_CONNECT_TIMEOUT_MS", connect_timeout_ms, 2000, 30000).

-spec reconnect_interval() -> pos_integer().
reconnect_interval() ->
    bounded_positive_env("SLG_STORE_RECONNECT_INTERVAL_MS", reconnect_interval_ms, 1000, 60000).

-spec mysql_options() -> list().
mysql_options() -> [
    {host, env_string("SLG_MYSQL_HOST", "127.0.0.1")},
    {port, env_integer("SLG_MYSQL_PORT", 3306, 1, 65535)},
    {user, env_string("SLG_MYSQL_USER", "slg")},
    {password, env_string("SLG_MYSQL_PASSWORD", "")},
    {database, env_string("SLG_MYSQL_DATABASE", "slg")},
    {connect_timeout, connect_timeout()},
    {query_timeout, query_timeout()},
    {keep_alive, 30000},
    %% 所有持久 deadline 和审计时间统一使用 UTC，禁止依赖数据库主机本地时区。
    {queries, [<<"SET time_zone = '+00:00'">>]},
    {log_warnings, true}
].

-spec redis_options() -> eredis:options().
redis_options() ->
    Password = case os:getenv("SLG_REDIS_PASSWORD") of
        false -> undefined;
        _ -> fun() -> os:getenv("SLG_REDIS_PASSWORD") end
    end,
    [
        {host, env_string("SLG_REDIS_HOST", "127.0.0.1")},
        {port, env_integer("SLG_REDIS_PORT", 6379, 1, 65535)},
        {database, env_integer("SLG_REDIS_DATABASE", 0, 0, 15)},
        {password, Password},
        {reconnect_sleep, reconnect_interval()},
        {connect_timeout, connect_timeout()}
    ].

-spec application_env(atom(), term()) -> term().
application_env(Key, Default) -> application:get_env(slg_store, Key, Default).

-spec bounded_positive_env(string(), atom(), pos_integer(), pos_integer()) -> pos_integer().
bounded_positive_env(Name, AppKey, Default, Maximum) ->
    AppDefault = application_env(AppKey, Default),
    env_integer(Name, AppDefault, 1, Maximum).

-spec env_boolean(string(), boolean()) -> boolean().
env_boolean(Name, Default) ->
    case os:getenv(Name) of
        "true" -> true;
        "false" -> false;
        false -> Default;
        Value -> error({invalid_environment, Name, Value})
    end.

-spec env_string(string(), string()) -> string().
env_string(Name, Default) ->
    case os:getenv(Name) of
        false -> Default;
        Value -> Value
    end.

-spec env_integer(string(), integer(), integer(), integer()) -> integer().
env_integer(Name, Default, Minimum, Maximum) ->
    Value = case os:getenv(Name) of
        false -> Default;
        String ->
            try list_to_integer(String)
            catch error:badarg -> error({invalid_environment, Name, String})
            end
    end,
    case is_integer(Value) andalso Value >= Minimum andalso Value =< Maximum of
        true -> Value;
        false -> error({invalid_environment, Name, Value})
    end.
