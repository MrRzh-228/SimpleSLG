-module(slg_world_error).

%% @doc 世界领域稳定错误映射；数据库/driver term 不跨 facade 或协议边界。
-export([new/2, new/3, from_store/1]).

-spec new(atom(), atom()) -> map().
new(Class, Code) -> new(Class, Code, false).

-spec new(atom(), atom(), boolean()) -> map().
new(Class, Code, Retryable) -> #{class => Class, code => Code, retryable => Retryable}.

-spec from_store(map()) -> map().
from_store(#{class := unavailable}) -> new(retryable, world_store_unavailable, true);
from_store(#{class := busy}) -> new(retryable, world_store_busy, true);
from_store(#{class := concurrency}) -> new(retryable, world_write_conflict, true);
from_store(#{class := constraint, code := 1062}) -> new(conflict, tile_occupied, false);
from_store(_Error) -> new(internal, world_store_failed, false).
