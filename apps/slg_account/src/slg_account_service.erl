-module(slg_account_service).

%% @doc 编排账号用例：校验、密码学处理、事务仓储与会话签发。
%% 本层不持有状态；所有幂等结果和令牌撤销状态均以 MySQL 为权威。

-export([register/1, login/1, refresh/1, logout/1]).

-spec register(term()) -> {ok, map()} | {error, map()}.
register(Request) ->
    case slg_account_validation:registration(Request) of
        {ok, #{command_id := CommandId, correlation_id := CorrelationId,
                account_name := AccountName, password := Password}} ->
            case slg_account_token:request_hash([AccountName, <<0>>, Password]) of
                {ok, RequestHash} ->
                    register_with_hash(CommandId, CorrelationId, RequestHash,
                        AccountName, Password);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec register_with_hash(binary(), binary(), binary(), binary(), binary()) ->
    {ok, map()} | {error, map()}.
register_with_hash(CommandId, CorrelationId, RequestHash, AccountName, Password) ->
    case slg_account_password:hash(Password) of
        {ok, PasswordHash} ->
            slg_account_repository:register(CommandId, CorrelationId, RequestHash,
                AccountName, PasswordHash);
        {error, Reason} -> {error, Reason}
    end.

-spec login(term()) -> {ok, map()} | {error, map()}.
login(Request) ->
    case slg_account_validation:login(Request) of
        {ok, #{command_id := CommandId, correlation_id := CorrelationId,
                account_name := AccountName, password := Password}} ->
            case slg_account_token:login_request_hash(AccountName, Password) of
                {ok, RequestHash} -> authenticate(CommandId, CorrelationId,
                    RequestHash, AccountName, Password);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec refresh(term()) -> {ok, map()} | {error, map()}.
refresh(Request) ->
    case slg_account_validation:refresh(Request) of
        {ok, #{command_id := CommandId, refresh_token := RefreshToken}} ->
            slg_account_session:rotate(CommandId, RefreshToken);
        {error, Reason} -> {error, Reason}
    end.

-spec logout(term()) -> {ok, map()} | {error, map()}.
logout(Request) ->
    case slg_account_validation:logout(Request) of
        {ok, #{command_id := CommandId, correlation_id := CorrelationId,
                refresh_token := RefreshToken}} ->
            case slg_account_token:logout_request_hash(RefreshToken) of
                {ok, RequestHash} ->
                    slg_account_repository:revoke_refresh(CommandId, CorrelationId,
                        RequestHash, slg_account_token:refresh_hash(RefreshToken));
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec authenticate(binary(), binary(), binary(), binary(), binary()) ->
    {ok, map()} | {error, map()}.
authenticate(CommandId, CorrelationId, RequestHash, AccountName, Password) ->
    %% bcrypt 不可用时返回可重试故障，不能把平台/NIF 故障伪装成“密码错误”。
    case slg_account_password:ready() of
        true -> authenticate_ready(CommandId, CorrelationId, RequestHash,
            AccountName, Password);
        false -> {error, slg_account_error:new(retryable,
            password_service_unavailable, true)}
    end.

-spec authenticate_ready(binary(), binary(), binary(), binary(), binary()) ->
    {ok, map()} | {error, map()}.
authenticate_ready(CommandId, CorrelationId, RequestHash, AccountName, Password) ->
    case slg_account_repository:find_credentials(AccountName) of
        {ok, #{account_id := AccountId, password_hash := PasswordHash, status := 1}} ->
            case slg_account_password:verify(Password, PasswordHash) of
                true -> slg_account_session:create(CommandId, CorrelationId,
                    RequestHash, AccountId);
                false -> invalid_credentials()
            end;
        {ok, #{password_hash := PasswordHash}} ->
            _ = slg_account_password:verify(Password, PasswordHash),
            invalid_credentials();
        {ok, not_found} ->
            %% 不存在账号也执行一次 bcrypt，缩小账号枚举的响应时间差异。
            ok = slg_account_password:burn(Password),
            invalid_credentials();
        {error, Reason} -> {error, Reason}
    end.

-spec invalid_credentials() -> {error, map()}.
invalid_credentials() ->
    {error, slg_account_error:new(unauthenticated, invalid_credentials)}.
