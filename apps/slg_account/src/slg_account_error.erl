-module(slg_account_error).

%% @doc 账号领域稳定错误模型；负责隔离存储错误并保留冲突、可重试与内部故障的语义。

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
%% 未识别的基础设施错误不得直接暴露内部 term，也不能默认允许客户端重试。
from_store(_Reason) -> new(internal, storage_failure).
