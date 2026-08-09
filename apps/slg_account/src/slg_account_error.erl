-module(slg_account_error).

-export([new/2, new/3, from_store/1]).

-spec new(atom(), atom()) -> map().
new(Class, Code) -> new(Class, Code, false).

-spec new(atom(), atom(), boolean()) -> map().
new(Class, Code, Retryable) ->
    #{class => Class, code => Code, retryable => Retryable}.

-spec from_store(term()) -> map().
from_store(#{class := unavailable}) -> new(retryable, storage_unavailable, true);
from_store(#{class := busy}) -> new(retryable, storage_busy, true);
from_store(#{class := concurrency}) -> new(retryable, storage_concurrency, true);
from_store(#{class := constraint}) -> new(conflict, account_exists);
from_store(_Reason) -> new(internal, storage_failure).
