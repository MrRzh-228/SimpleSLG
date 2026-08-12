-module(slg_store_error).

%% @doc 将驱动错误收敛为稳定、无敏感信息的失败分类。
%% 仅锁等待超时/死锁、连接不可用和准入繁忙可重试；未知查询错误默认失败关闭。

-export([mysql/1, redis/1, unavailable/1, busy/1]).

-type store_error() :: #{
    class := atom(),
    retryable := boolean(),
    backend => mysql | redis,
    code => integer()
}.

-export_type([store_error/0]).

-spec mysql(term()) -> store_error().
mysql({{Code, SqlState, Message}, _Stacktrace}) when is_integer(Code) ->
    %% mysql:transaction/3 在重试耗尽后会附带 stacktrace，先解包才能保留死锁的 retryable 语义。
    mysql({Code, SqlState, Message});
mysql({Code, _SqlState, _Message}) when Code =:= 1062 ->
    #{class => constraint, code => Code, retryable => false};
mysql({Code, _SqlState, _Message}) when Code =:= 1205; Code =:= 1213 ->
    #{class => concurrency, code => Code, retryable => true};
mysql({Code, _SqlState, _Message}) when is_integer(Code) ->
    %% 保留 numeric MySQL code 便于定位 schema/SQL 部署错误；不记录 SQL 或凭据。
    #{class => query_failed, backend => mysql, code => Code, retryable => false};
mysql(busy) -> busy(mysql);
mysql(_Reason) -> #{class => query_failed, backend => mysql, retryable => false}.

-spec redis(no_connection | binary()) -> store_error().
redis(no_connection) -> unavailable(redis);
redis(_Reason) -> #{class => command_failed, backend => redis, retryable => false}.

-spec unavailable(mysql | redis) -> store_error().
unavailable(Backend) -> #{class => unavailable, backend => Backend, retryable => true}.

-spec busy(mysql | redis) -> store_error().
busy(Backend) -> #{class => busy, backend => Backend, retryable => true}.
