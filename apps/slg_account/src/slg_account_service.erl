-module(slg_account_service).

%% @doc 编排账号用例：校验、密码学处理、事务仓储与会话签发。
%% 本层不持有状态；所有幂等结果和令牌撤销状态均以 MySQL 为权威。

-export([register/1, registration_status/1, login/1, refresh/1, logout/1]).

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
    case {slg_account_password:hash(Password), slg_account_token:registration_id(CommandId)} of
        {{ok, PasswordHash}, {ok, RegistrationId}} ->
            %% 跨 application 只依赖玩家领域公开 facade，配置模块仍是 slg_player 的内部实现。
            World = slg_player_api:registration_world(),
            case slg_account_repository:register(CommandId, CorrelationId, RequestHash,
                    AccountName, PasswordHash, RegistrationId, World) of
                {ok, Registration} -> complete_registration(Registration);
                {error, Reason} -> {error, Reason}
            end;
        {{error, Reason}, _} -> {error, Reason};
        {_, {error, Reason}} -> {error, Reason}
    end.

-spec registration_status(binary()) -> {ok, map()} | {error, map()}.
registration_status(RegistrationId) ->
    %% GET 既是查询也是无副作用可重放的恢复触发器；客户端无需再次提交含密码的 POST。
    slg_player_api:resume_registration(RegistrationId).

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
                true ->
                    case slg_account_session:create(CommandId, CorrelationId,
                            RequestHash, AccountId) of
                        {ok, Session} -> add_player_summary(AccountId, Session);
                        {error, Reason} -> {error, Reason}
                    end;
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

-spec complete_registration(map()) -> {ok, map()} | {error, map()}.
complete_registration(Registration = #{registration_id := RegistrationId}) ->
    case slg_player_api:resume_registration(RegistrationId) of
        {ok, Saga} -> {ok, registration_result(Registration, Saga)};
        %% 账号和 Saga 起点已经权威提交。初始化依赖暂时不可用时返回 pending，客户端可查询或原命令重试。
        {error, #{retryable := true}} ->
            {ok, Registration#{registration_status => pending}};
        {error, Reason} -> {error, Reason}
    end.

-spec registration_result(map(), map()) -> map().
registration_result(Registration, Saga) ->
    Result = Registration#{registration_status => maps:get(status, Saga)},
    maps:merge(Result, maps:with([player, last_error_code], Saga)).

-spec add_player_summary(pos_integer(), map()) -> {ok, map()} | {error, map()}.
add_player_summary(AccountId, Session) ->
    case slg_player_api:summary_by_account(AccountId) of
        {ok, Player} when is_map(Player) -> {ok, Session#{player => Player}};
        {ok, not_found} -> {ok, Session#{registration_status => pending}};
        {error, #{retryable := true}} -> {ok, Session#{registration_status => pending}};
        {error, Reason} -> {error, Reason}
    end.
