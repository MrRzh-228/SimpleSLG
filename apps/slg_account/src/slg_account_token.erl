-module(slg_account_token).

%% @doc Access JWT 与 Refresh Token 的密码学实现。
%% Refresh Token 对外只出现原文，数据库仅保存 SHA-256；
%% 登录和轮换令牌通过分域 HMAC 确定性派生，使跨节点命令重放不需要持久化原文。

-export([issue_access/1, issue_access_for_command/3, verify/1,
    refresh_hash/1, request_hash/1, login_request_hash/2, refresh_request_hash/1,
    logout_request_hash/1, registration_id/1, login_refresh/2, replacement_refresh/2]).

-define(ISSUER, <<"slg-server">>).
-define(AUDIENCE, <<"slg-game">>).

-spec issue_access(pos_integer()) -> {ok, map()} | {error, map()}.
issue_access(AccountId) when is_integer(AccountId), AccountId > 0 ->
    issue_access(AccountId, erlang:system_time(second), random_token(16)).

-spec issue_access_for_command(pos_integer(), binary(), non_neg_integer()) ->
    {ok, map()} | {error, map()}.
issue_access_for_command(AccountId, CommandId, IssuedAt) ->
    %% command_id、首次签发时间和确定性 jti 共同保证跨 logic 节点重放得到相同 JWT。
    case keyed_hash(<<"access.command">>, CommandId) of
        {ok, JtiBytes} -> issue_access(AccountId, IssuedAt, base64url(JtiBytes));
        {error, Reason} -> {error, Reason}
    end.

-spec issue_access(pos_integer(), non_neg_integer(), binary()) ->
    {ok, map()} | {error, map()}.
issue_access(AccountId, Now, Jti) ->
    case slg_account_config:jwt_secret() of
        {ok, Secret} ->
            ExpiresAt = Now + slg_account_config:access_token_ttl_seconds(),
            Claims = #{
                <<"iss">> => ?ISSUER,
                <<"aud">> => ?AUDIENCE,
                <<"typ">> => <<"access">>,
                <<"sub">> => integer_to_binary(AccountId),
                <<"iat">> => Now,
                <<"exp">> => ExpiresAt,
                <<"jti">> => Jti
            },
            try
                Jwk = jose_jwk:from_oct(Secret),
                Signed = jose_jwt:sign(Jwk,
                    #{<<"alg">> => <<"HS256">>, <<"typ">> => <<"JWT">>}, Claims),
                {_, Compact} = jose_jws:compact(Signed),
                {ok, #{access_token => Compact, expires_at => ExpiresAt,
                    token_type => <<"Bearer">>}}
            catch
                _:_ -> unavailable()
            end;
        {error, _} -> unavailable()
    end.

-spec verify(binary()) -> {ok, map()} | {error, map()}.
verify(Token) when is_binary(Token), byte_size(Token) =< 4096 ->
    case slg_account_config:jwt_secret() of
        {ok, Secret} -> verify_with_secret(Token, Secret);
        {error, _} -> unavailable()
    end;
verify(_Token) -> unauthorized().

-spec refresh_hash(binary()) -> binary().
refresh_hash(Token) -> crypto:hash(sha256, Token).

-spec request_hash(iodata()) -> {ok, binary()} | {error, map()}.
request_hash(RequestData) ->
    keyed_hash(<<"account.register">>, RequestData).

-spec login_request_hash(binary(), binary()) -> {ok, binary()} | {error, map()}.
login_request_hash(AccountName, Password) ->
    keyed_hash(<<"account.login.request">>, [AccountName, <<0>>, Password]).

-spec refresh_request_hash(binary()) -> {ok, binary()} | {error, map()}.
refresh_request_hash(CurrentToken) ->
    keyed_hash(<<"account.refresh.request">>, CurrentToken).

-spec logout_request_hash(binary()) -> {ok, binary()} | {error, map()}.
logout_request_hash(CurrentToken) ->
    keyed_hash(<<"account.logout.request">>, CurrentToken).

-spec registration_id(binary()) -> {ok, binary()} | {error, map()}.
registration_id(CommandId) ->
    case keyed_hash(<<"account.registration.id">>, CommandId) of
        {ok, Bytes} -> {ok, base64url(Bytes)};
        {error, Reason} -> {error, Reason}
    end.

-spec login_refresh(binary(), pos_integer()) ->
    {ok, {binary(), binary()}} | {error, map()}.
login_refresh(CommandId, AccountId) ->
    case keyed_hash(<<"account.login.refresh">>,
            [CommandId, <<0>>, integer_to_binary(AccountId)]) of
        {ok, TokenBytes} ->
            Token = base64url(TokenBytes),
            {ok, {Token, refresh_hash(Token)}};
        {error, Reason} -> {error, Reason}
    end.

-spec replacement_refresh(binary(), binary()) ->
    {ok, {binary(), binary()}} | {error, map()}.
replacement_refresh(CommandId, CurrentHash) ->
    %% HMAC 输入包含旧令牌摘要和命令 ID；无需保存新令牌原文也能重建丢失响应。
    case keyed_hash(<<"account.refresh.replacement">>, [CommandId, <<0>>, CurrentHash]) of
        {ok, TokenBytes} ->
            Token = base64url(TokenBytes),
            {ok, {Token, refresh_hash(Token)}};
        {error, Reason} -> {error, Reason}
    end.

-spec verify_with_secret(binary(), binary()) -> {ok, map()} | {error, map()}.
verify_with_secret(Token, Secret) ->
    try jose_jwt:verify_strict(jose_jwk:from_oct(Secret), [<<"HS256">>], Token) of
        {true, Jwt, _Jws} ->
            {_, Claims} = jose_jwt:to_map(Jwt),
            validate_claims(Claims);
        _ -> unauthorized()
    catch
        _:_ -> unauthorized()
    end.

-spec validate_claims(map()) -> {ok, map()} | {error, map()}.
validate_claims(#{
        <<"iss">> := ?ISSUER,
        <<"aud">> := ?AUDIENCE,
        <<"typ">> := <<"access">>,
        <<"sub">> := Subject,
        <<"exp">> := ExpiresAt
    }) when is_binary(Subject), is_integer(ExpiresAt) ->
    Parsed = try {ok, binary_to_integer(Subject)} catch _:_ -> error end,
    Now = erlang:system_time(second),
    case Parsed of
        {ok, AccountId} when AccountId > 0, ExpiresAt > Now ->
            {ok, #{account_id => AccountId, expires_at => ExpiresAt}};
        _ -> unauthorized()
    end;
validate_claims(_Claims) -> unauthorized().

-spec random_token(pos_integer()) -> binary().
random_token(Bytes) ->
    base64url(crypto:strong_rand_bytes(Bytes)).

-spec keyed_hash(binary(), iodata()) -> {ok, binary()} | {error, map()}.
keyed_hash(Domain, Data) ->
    %% domain separator 防止不同用途的相同输入复用同一个 HMAC 结果。
    case slg_account_config:jwt_secret() of
        {ok, Secret} -> {ok, crypto:mac(hmac, sha256, Secret, [Domain, <<0>>, Data])};
        {error, _} -> unavailable()
    end.

-spec base64url(binary()) -> binary().
base64url(Binary) -> base64:encode(Binary, #{mode => urlsafe, padding => false}).

-spec unauthorized() -> {error, map()}.
unauthorized() -> {error, slg_account_error:new(unauthenticated, invalid_access_token)}.

-spec unavailable() -> {error, map()}.
unavailable() -> {error, slg_account_error:new(retryable, token_service_unavailable, true)}.
