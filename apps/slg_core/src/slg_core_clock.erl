-module(slg_core_clock).

%% @doc 业务 UTC clock 适配器。生产默认使用系统 wall clock，测试可注入确定性 provider。
-export([utc_seconds/0]).

-callback utc_seconds() -> non_neg_integer().

-spec utc_seconds() -> non_neg_integer().
utc_seconds() ->
    Provider = application:get_env(slg_core, clock_module, slg_core_system_clock),
    case Provider:utc_seconds() of
        Value when is_integer(Value), Value >= 0 -> Value;
        _ -> error({invalid_clock_value, Provider})
    end.
