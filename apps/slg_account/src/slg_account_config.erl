-module(slg_account_config).

%% @doc 认证参数的集中边界；密钥长度、bcrypt cost 和令牌 TTL 在进入密码学代码前校验。

-export([bcrypt_log_rounds/0, access_token_ttl_seconds/0,
    refresh_token_ttl_seconds/0, jwt_secret/0]).

-spec bcrypt_log_rounds() -> 4..31.
bcrypt_log_rounds() -> integer_env("SLG_BCRYPT_LOG_ROUNDS", bcrypt_log_rounds, 12, 4, 31).

-spec access_token_ttl_seconds() -> pos_integer().
access_token_ttl_seconds() ->
    integer_env("SLG_ACCESS_TOKEN_TTL_SECONDS", access_token_ttl_seconds, 900, 60, 86400).

-spec refresh_token_ttl_seconds() -> pos_integer().
refresh_token_ttl_seconds() ->
    integer_env("SLG_REFRESH_TOKEN_TTL_SECONDS", refresh_token_ttl_seconds,
        2592000, 300, 31536000).

-spec jwt_secret() -> {ok, binary()} | {error, missing_jwt_secret | weak_jwt_secret}.
jwt_secret() ->
    %% 禁止使用短密钥静默签发 JWT；缺失或弱密钥统一使 token 服务失败关闭。
    Value = case os:getenv("SLG_JWT_SECRET") of
        false -> application:get_env(slg_account, jwt_secret, undefined);
        EnvSecret -> unicode:characters_to_binary(EnvSecret)
    end,
    case Value of
        ValidSecret when is_binary(ValidSecret), byte_size(ValidSecret) >= 32 -> {ok, ValidSecret};
        undefined -> {error, missing_jwt_secret};
        _ -> {error, weak_jwt_secret}
    end.

-spec integer_env(string(), atom(), integer(), integer(), integer()) -> integer().
integer_env(Name, Key, Default, Min, Max) ->
    Value = case os:getenv(Name) of
        false -> application:get_env(slg_account, Key, Default);
        Text -> try list_to_integer(Text) catch error:badarg -> Default end
    end,
    case is_integer(Value) andalso Value >= Min andalso Value =< Max of
        true -> Value;
        false -> Default
    end.
