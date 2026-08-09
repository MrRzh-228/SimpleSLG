-module(slg_store_error).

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
    mysql({Code, SqlState, Message});
mysql({Code, _SqlState, _Message}) when Code =:= 1062 ->
    #{class => constraint, code => Code, retryable => false};
mysql({Code, _SqlState, _Message}) when Code =:= 1205; Code =:= 1213 ->
    #{class => concurrency, code => Code, retryable => true};
mysql(busy) -> busy(mysql);
mysql(_Reason) -> #{class => query_failed, backend => mysql, retryable => false}.

-spec redis(no_connection | binary()) -> store_error().
redis(no_connection) -> unavailable(redis);
redis(_Reason) -> #{class => command_failed, backend => redis, retryable => false}.

-spec unavailable(mysql | redis) -> store_error().
unavailable(Backend) -> #{class => unavailable, backend => Backend, retryable => true}.

-spec busy(mysql | redis) -> store_error().
busy(Backend) -> #{class => busy, backend => Backend, retryable => true}.
