-module(slg_player_error).

%% @doc 玩家领域的稳定失败分类；数据库内部 term 不得穿透到 Gateway。

-export([new/2, new/3, from_store/1]).

-spec new(atom(), atom()) -> map().
new(Class, Code) -> new(Class, Code, false).

-spec new(atom(), atom(), boolean()) -> map().
new(Class, Code, Retryable) ->
    #{class => Class, code => Code, retryable => Retryable}.

-spec from_store(map()) -> map().
from_store(#{class := constraint}) -> new(conflict, registration_conflict);
from_store(#{class := concurrency}) -> new(retryable, player_concurrency, true);
from_store(#{class := busy}) -> new(retryable, player_store_busy, true);
from_store(#{class := unavailable}) -> new(retryable, player_store_unavailable, true);
from_store(_Error) -> new(internal, player_store_failure).
