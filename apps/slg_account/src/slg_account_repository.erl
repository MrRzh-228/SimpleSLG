-module(slg_account_repository).

%% @doc 账号权威状态与幂等命令的 MySQL 仓储。
%% 注册、刷新令牌轮换/撤销、命令结果和 Outbox 事件必须在各自同一个事务中提交。

-export([register/7, find_credentials/1, create_session/6, rotate_refresh/5,
    revoke_refresh/4]).

-spec register(binary(), binary(), binary(), binary(), binary(), binary(), map()) ->
    {ok, map()} | {error, map()}.
register(CommandId, CorrelationId, RequestHash, AccountName, PasswordHash,
        RegistrationId, World) ->
    case slg_store_api:transaction(fun(Tx) ->
            register_tx(Tx, CommandId, CorrelationId, RequestHash,
                AccountName, PasswordHash, RegistrationId, World)
        end) of
        {ok, Result} when is_map(Result) -> {ok, Result#{account_name => AccountName}};
        {error, #{class := StoreClass} = StoreError}
                when StoreClass =:= unavailable; StoreClass =:= busy;
                    StoreClass =:= concurrency; StoreClass =:= constraint;
                    StoreClass =:= query_failed ->
            {error, slg_account_error:from_store(StoreError)};
        {error, #{code := _} = DomainError} -> {error, DomainError};
        {error, _Reason} -> {error, slg_account_error:new(internal, registration_failed)}
    end.

-spec find_credentials(binary()) -> {ok, not_found | map()} | {error, map()}.
find_credentials(AccountName) ->
    Sql = <<"SELECT id, password_hash, status FROM accounts WHERE account_name = ? LIMIT 1">>,
    case slg_store_api:query(Sql, [AccountName]) of
        {ok, _Columns, []} -> {ok, not_found};
        {ok, _Columns, [[AccountId, PasswordHash, Status]]} ->
            {ok, #{account_id => AccountId, password_hash => to_binary(PasswordHash), status => Status}};
        {error, Reason} -> {error, slg_account_error:from_store(Reason)};
        _ -> {error, slg_account_error:new(internal, account_lookup_failed)}
    end.

-spec create_session(binary(), binary(), binary(), pos_integer(), binary(), non_neg_integer()) ->
    {ok, non_neg_integer()} | {error, map()}.
create_session(CommandId, CorrelationId, RequestHash, AccountId, RefreshHash,
        ProposedIssuedAt) ->
    case slg_store_api:transaction(fun(Tx) ->
            create_session_tx(Tx, CommandId, CorrelationId, RequestHash,
                AccountId, RefreshHash, ProposedIssuedAt)
        end) of
        {ok, IssuedAt} -> {ok, IssuedAt};
        {error, #{class := StoreClass} = StoreError}
                when StoreClass =:= unavailable; StoreClass =:= busy;
                    StoreClass =:= concurrency; StoreClass =:= constraint;
                    StoreClass =:= query_failed ->
            {error, slg_account_error:from_store(StoreError)};
        {error, #{code := _} = DomainError} -> {error, DomainError};
        {error, _Reason} -> {error, slg_account_error:new(internal, login_failed)}
    end.

-spec rotate_refresh(binary(), binary(), binary(), binary(), non_neg_integer()) ->
    {ok, pos_integer(), non_neg_integer()} | {error, map()}.
rotate_refresh(CommandId, RequestHash, CurrentHash, ReplacementHash, ProposedIssuedAt) ->
    case slg_store_api:transaction(fun(Tx) ->
            rotate_refresh_tx(Tx, CommandId, RequestHash, CurrentHash,
                ReplacementHash, ProposedIssuedAt)
        end) of
        {ok, {AccountId, IssuedAt}} -> {ok, AccountId, IssuedAt};
        {error, #{class := StoreClass} = StoreError}
                when StoreClass =:= unavailable; StoreClass =:= busy;
                    StoreClass =:= concurrency; StoreClass =:= constraint;
                    StoreClass =:= query_failed ->
            {error, slg_account_error:from_store(StoreError)};
        {error, #{code := _} = DomainError} -> {error, DomainError};
        {error, _Reason} -> {error, slg_account_error:new(internal, refresh_failed)}
    end.

-spec revoke_refresh(binary(), binary(), binary(), binary()) ->
    {ok, map()} | {error, map()}.
revoke_refresh(CommandId, CorrelationId, RequestHash, CurrentHash) ->
    case slg_store_api:transaction(fun(Tx) ->
            revoke_refresh_tx(Tx, CommandId, CorrelationId, RequestHash, CurrentHash)
        end) of
        {ok, AccountId} -> {ok, #{account_id => AccountId, logged_out => true}};
        {error, #{class := StoreClass} = StoreError}
                when StoreClass =:= unavailable; StoreClass =:= busy;
                    StoreClass =:= concurrency; StoreClass =:= constraint;
                    StoreClass =:= query_failed ->
            {error, slg_account_error:from_store(StoreError)};
        {error, #{code := _} = DomainError} -> {error, DomainError};
        {error, _Reason} -> {error, slg_account_error:new(internal, logout_failed)}
    end.

-spec register_tx(slg_store_api:tx(), binary(), binary(), binary(), binary(), binary(),
    binary(), map()) -> {ok, map()} | {error, term()}.
register_tx(Tx, CommandId, CorrelationId, RequestHash, AccountName, PasswordHash,
        RegistrationId, World) ->
    %% 先占位 processed_commands；唯一键把并发重复请求串行化为同一条命令记录。
    %% ON DUPLICATE KEY 只做无副作用更新，随后在行锁内核对命令类型与请求摘要。
    InsertCommand = <<"INSERT INTO processed_commands "
        "(command_id, command_type, request_hash, expires_at) "
        "VALUES (?, 'account.register', ?, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 7 DAY)) "
        "ON DUPLICATE KEY UPDATE command_id = VALUES(command_id)">>,
    case slg_store_api:query(Tx, InsertCommand, [CommandId, RequestHash]) of
        ok -> resolve_registration(Tx, CommandId, CorrelationId, RequestHash,
            AccountName, PasswordHash, RegistrationId, World);
        {error, Reason} -> {error, Reason}
    end.

-spec resolve_registration(slg_store_api:tx(), binary(), binary(), binary(), binary(), binary(),
    binary(), map()) -> {ok, map()} | {error, term()}.
resolve_registration(Tx, CommandId, CorrelationId, RequestHash, AccountName, PasswordHash,
        RegistrationId, World) ->
    %% FOR UPDATE 保证只有一个事务创建账号；同 ID 不同请求会命中 command_id_reused。
    Sql = <<"SELECT command_type, request_hash, CAST(result_payload AS CHAR) "
        "FROM processed_commands WHERE command_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [CommandId]) of
        {ok, _Columns, [[<<"account.register">>, RequestHash, Result]]} ->
            case nullish(Result) of
                true -> create_account(Tx, CommandId, CorrelationId,
                    AccountName, PasswordHash, RegistrationId, World);
                false -> existing_registration(Result)
            end;
        {ok, _Columns, [_Other]} ->
            {error, slg_account_error:new(conflict, command_id_reused)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_account_error:new(internal, command_resolution_failed)}
    end.

-spec create_account(slg_store_api:tx(), binary(), binary(), binary(), binary(), binary(), map()) ->
    {ok, map()} | {error, term()}.
create_account(Tx, CommandId, CorrelationId, AccountName, PasswordHash,
        RegistrationId, World) ->
    case slg_store_api:query(Tx,
            <<"INSERT INTO accounts (account_name, password_hash) VALUES (?, ?)">>,
            [AccountName, PasswordHash]) of
        ok ->
            case slg_store_api:query(Tx, <<"SELECT LAST_INSERT_ID()">>, []) of
                {ok, _Columns, [[AccountId]]} ->
                    create_registration_saga(Tx, CommandId, CorrelationId,
                        AccountId, AccountName, RegistrationId, World);
                {error, Reason} -> {error, Reason};
                _ -> {error, slg_account_error:new(internal, account_id_missing)}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec create_registration_saga(slg_store_api:tx(), binary(), binary(), pos_integer(), binary(),
    binary(), map()) -> {ok, map()} | {error, term()}.
create_registration_saga(Tx, CommandId, CorrelationId, AccountId, AccountName,
        RegistrationId, World) ->
    WorldId = maps:get(world_id, World),
    EnsureWorld = <<"INSERT INTO worlds (id, world_name, width, height) VALUES (?, ?, ?, ?) "
        "ON DUPLICATE KEY UPDATE id = VALUES(id)">>,
    case slg_store_api:query(Tx, EnsureWorld, [WorldId, maps:get(world_name, World),
            maps:get(width, World), maps:get(height, World)]) of
        ok ->
            SagaSql = <<"INSERT INTO registration_sagas "
                "(registration_id, command_id, correlation_id, account_id, world_id, "
                "player_name, player_name_normalized, status) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 'account_created')">>,
            case slg_store_api:query(Tx, SagaSql, [RegistrationId, CommandId,
                    CorrelationId, AccountId, WorldId, AccountName, AccountName]) of
                ok -> finish_registration(Tx, CommandId, CorrelationId, AccountId,
                    AccountName, RegistrationId);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec finish_registration(slg_store_api:tx(), binary(), binary(), pos_integer(), binary(),
    binary()) -> {ok, map()} | {error, term()}.
finish_registration(Tx, CommandId, CorrelationId, AccountId, AccountName, RegistrationId) ->
    Result = #{account_id => AccountId, registration_id => RegistrationId},
    Payload = iolist_to_binary(json:encode(Result)),
    case slg_store_api:query(Tx,
            <<"UPDATE processed_commands SET owner_id = ?, result_payload = ?, "
                "processed_at = UTC_TIMESTAMP(6) WHERE command_id = ?">>,
            [AccountId, Payload, CommandId]) of
        ok ->
            %% Outbox 与账号、命令结果共用 Tx；事务回滚时三者必须一起消失。
            Event = #{event_id => event_id(), aggregate_type => <<"account">>,
                aggregate_id => AccountId, event_type => <<"account.registered">>,
                correlation_id => CorrelationId,
                payload => #{account_id => AccountId, account_name => AccountName},
                payload_version => 1},
            case slg_store_api:enqueue_outbox(Tx, Event) of
                ok -> {ok, Result};
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec existing_registration(binary()) -> {ok, map()} | {error, map()}.
existing_registration(Json) ->
    try json:decode(Json) of
        #{<<"account_id">> := AccountId, <<"registration_id">> := RegistrationId}
                when is_integer(AccountId), AccountId > 0, is_binary(RegistrationId) ->
            {ok, #{account_id => AccountId, registration_id => RegistrationId}};
        _ -> {error, slg_account_error:new(internal, invalid_command_result)}
    catch
        _:_ -> {error, slg_account_error:new(internal, invalid_command_result)}
    end.

-spec existing_account_id(binary()) -> {ok, pos_integer()} | {error, map()}.
existing_account_id(Json) ->
    try json:decode(Json) of
        #{<<"account_id">> := AccountId} when is_integer(AccountId), AccountId > 0 ->
            {ok, AccountId};
        _ -> {error, slg_account_error:new(internal, invalid_command_result)}
    catch
        _:_ -> {error, slg_account_error:new(internal, invalid_command_result)}
    end.

-spec create_session_tx(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    binary(), non_neg_integer()) -> {ok, non_neg_integer()} | {error, term()}.
create_session_tx(Tx, CommandId, CorrelationId, RequestHash, AccountId, RefreshHash,
        ProposedIssuedAt) ->
    InsertCommand = <<"INSERT INTO processed_commands "
        "(command_id, command_type, request_hash, expires_at) "
        "VALUES (?, 'account.login', ?, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? SECOND)) "
        "ON DUPLICATE KEY UPDATE command_id = VALUES(command_id)">>,
    Params = [CommandId, RequestHash, slg_account_config:refresh_token_ttl_seconds()],
    case slg_store_api:query(Tx, InsertCommand, Params) of
        ok -> resolve_login(Tx, CommandId, CorrelationId, RequestHash,
            AccountId, RefreshHash, ProposedIssuedAt);
        {error, Reason} -> {error, Reason}
    end.

-spec resolve_login(slg_store_api:tx(), binary(), binary(), binary(), pos_integer(),
    binary(), non_neg_integer()) -> {ok, non_neg_integer()} | {error, term()}.
resolve_login(Tx, CommandId, CorrelationId, RequestHash, AccountId, RefreshHash,
        ProposedIssuedAt) ->
    Sql = <<"SELECT command_type, request_hash, CAST(result_payload AS CHAR) "
        "FROM processed_commands WHERE command_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [CommandId]) of
        {ok, _Columns, [[<<"account.login">>, RequestHash, Result]]} ->
            case nullish(Result) of
                true -> execute_login(Tx, CommandId, CorrelationId, AccountId,
                    RefreshHash, ProposedIssuedAt);
                false -> replay_login(Tx, Result, AccountId)
            end;
        {ok, _Columns, [_Other]} ->
            {error, slg_account_error:new(conflict, command_id_reused)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_account_error:new(internal, command_resolution_failed)}
    end.

-spec execute_login(slg_store_api:tx(), binary(), binary(), pos_integer(), binary(),
    non_neg_integer()) -> {ok, non_neg_integer()} | {error, term()}.
execute_login(Tx, CommandId, CorrelationId, AccountId, RefreshHash, IssuedAt) ->
    %% 密码校验之后仍在事务内锁定 active 账号，避免账号停用与会话签发交错提交。
    case active_account(Tx, AccountId) of
        true ->
            Sql = <<"INSERT INTO refresh_tokens (token_hash, account_id, expires_at) "
                "VALUES (?, ?, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? SECOND))">>,
            case slg_store_api:query(Tx, Sql,
                    [RefreshHash, AccountId, slg_account_config:refresh_token_ttl_seconds()]) of
                ok -> finish_login_command(Tx, CommandId, CorrelationId, AccountId, IssuedAt);
                {error, Reason} -> {error, Reason}
            end;
        false -> invalid_credentials();
        {error, Reason} -> {error, Reason}
    end.

-spec finish_login_command(slg_store_api:tx(), binary(), binary(), pos_integer(),
    non_neg_integer()) -> {ok, non_neg_integer()} | {error, term()}.
finish_login_command(Tx, CommandId, CorrelationId, AccountId, IssuedAt) ->
    Payload = iolist_to_binary(json:encode(#{account_id => AccountId, issued_at => IssuedAt})),
    Sql = <<"UPDATE processed_commands SET owner_id = ?, result_payload = ?, "
        "processed_at = UTC_TIMESTAMP(6) WHERE command_id = ?">>,
    case slg_store_api:query(Tx, Sql, [AccountId, Payload, CommandId]) of
        ok ->
            Event = #{event_id => event_id(), aggregate_type => <<"account">>,
                aggregate_id => AccountId, event_type => <<"account.session.created">>,
                correlation_id => CorrelationId,
                payload => #{account_id => AccountId}, payload_version => 1},
            case slg_store_api:enqueue_outbox(Tx, Event) of
                ok -> {ok, IssuedAt};
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec replay_login(slg_store_api:tx(), binary(), pos_integer()) ->
    {ok, non_neg_integer()} | {error, term()}.
replay_login(Tx, Json, ExpectedAccountId) ->
    try json:decode(Json) of
        #{<<"account_id">> := ExpectedAccountId, <<"issued_at">> := IssuedAt}
                when is_integer(IssuedAt), IssuedAt >= 0 ->
            case active_account(Tx, ExpectedAccountId) of
                true -> {ok, IssuedAt};
                false -> invalid_credentials();
                {error, Reason} -> {error, Reason}
            end;
        _ -> {error, slg_account_error:new(conflict, command_id_reused)}
    catch
        _:_ -> {error, slg_account_error:new(internal, invalid_command_result)}
    end.

-spec rotate_refresh_tx(slg_store_api:tx(), binary(), binary(), binary(), binary(),
    non_neg_integer()) -> {ok, {pos_integer(), non_neg_integer()}} | {error, term()}.
rotate_refresh_tx(Tx, CommandId, RequestHash, CurrentHash, ReplacementHash, ProposedIssuedAt) ->
    %% 刷新命令结果的保留期与 Refresh Token 生命周期一致，覆盖客户端可能发生的断线重试。
    InsertCommand = <<"INSERT INTO processed_commands "
        "(command_id, command_type, request_hash, expires_at) "
        "VALUES (?, 'account.refresh', ?, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? SECOND)) "
        "ON DUPLICATE KEY UPDATE command_id = VALUES(command_id)">>,
    Params = [CommandId, RequestHash, slg_account_config:refresh_token_ttl_seconds()],
    case slg_store_api:query(Tx, InsertCommand, Params) of
        ok -> resolve_refresh(Tx, CommandId, RequestHash, CurrentHash,
            ReplacementHash, ProposedIssuedAt);
        {error, Reason} -> {error, Reason}
    end.

-spec resolve_refresh(slg_store_api:tx(), binary(), binary(), binary(), binary(),
    non_neg_integer()) -> {ok, {pos_integer(), non_neg_integer()}} | {error, term()}.
resolve_refresh(Tx, CommandId, RequestHash, CurrentHash, ReplacementHash, ProposedIssuedAt) ->
    %% 锁定命令行后，首次执行与重放只能二选一；跨节点并发请求也由 MySQL 串行化。
    Sql = <<"SELECT command_type, request_hash, CAST(result_payload AS CHAR) "
        "FROM processed_commands WHERE command_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [CommandId]) of
        {ok, _Columns, [[<<"account.refresh">>, RequestHash, Result]]} ->
            case nullish(Result) of
                true -> execute_refresh(Tx, CommandId, CurrentHash,
                    ReplacementHash, ProposedIssuedAt);
                false -> replay_refresh(Tx, Result)
            end;
        {ok, _Columns, [_Other]} ->
            {error, slg_account_error:new(conflict, command_id_reused)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_account_error:new(internal, command_resolution_failed)}
    end.

-spec execute_refresh(slg_store_api:tx(), binary(), binary(), binary(), non_neg_integer()) ->
    {ok, {pos_integer(), non_neg_integer()}} | {error, term()}.
execute_refresh(Tx, CommandId, CurrentHash, ReplacementHash, IssuedAt) ->
    %% 同时锁定有效令牌及 active 账号。账号停用与刷新因此具有明确提交顺序。
    Select = <<"SELECT rt.account_id FROM refresh_tokens rt "
        "INNER JOIN accounts a ON a.id = rt.account_id AND a.status = 1 "
        "WHERE rt.token_hash = ? AND rt.revoked_at IS NULL "
        "AND rt.expires_at > UTC_TIMESTAMP(6) FOR UPDATE">>,
    case slg_store_api:query(Tx, Select, [CurrentHash]) of
        {ok, _Columns, [[AccountId]]} ->
            rotate_refresh_for_account(Tx, CommandId, CurrentHash,
                ReplacementHash, AccountId, IssuedAt);
        {ok, _Columns, []} -> invalid_refresh();
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_account_error:new(internal, refresh_lookup_failed)}
    end.

-spec rotate_refresh_for_account(slg_store_api:tx(), binary(), binary(), binary(),
    pos_integer(), non_neg_integer()) ->
    {ok, {pos_integer(), non_neg_integer()}} | {error, term()}.
rotate_refresh_for_account(Tx, CommandId, CurrentHash, ReplacementHash, AccountId, IssuedAt) ->
    %% 撤销旧摘要、插入新摘要和保存可重放结果必须原子完成，禁止出现半轮换状态。
    Update = <<"UPDATE refresh_tokens SET revoked_at = UTC_TIMESTAMP(6), "
        "last_used_at = UTC_TIMESTAMP(6), replaced_by_hash = ? WHERE token_hash = ?">>,
    Insert = <<"INSERT INTO refresh_tokens (token_hash, account_id, expires_at) "
        "VALUES (?, ?, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? SECOND))">>,
    case slg_store_api:query(Tx, Update, [ReplacementHash, CurrentHash]) of
        ok ->
            case slg_store_api:query(Tx, Insert,
                    [ReplacementHash, AccountId, slg_account_config:refresh_token_ttl_seconds()]) of
                ok -> finish_refresh_command(Tx, CommandId, AccountId, IssuedAt);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec finish_refresh_command(slg_store_api:tx(), binary(), pos_integer(), non_neg_integer()) ->
    {ok, {pos_integer(), non_neg_integer()}} | {error, term()}.
finish_refresh_command(Tx, CommandId, AccountId, IssuedAt) ->
    Payload = iolist_to_binary(json:encode(#{account_id => AccountId, issued_at => IssuedAt})),
    Sql = <<"UPDATE processed_commands SET owner_id = ?, result_payload = ?, "
        "processed_at = UTC_TIMESTAMP(6) WHERE command_id = ?">>,
    case slg_store_api:query(Tx, Sql, [AccountId, Payload, CommandId]) of
        ok -> {ok, {AccountId, IssuedAt}};
        {error, Reason} -> {error, Reason}
    end.

-spec replay_refresh(slg_store_api:tx(), binary()) ->
    {ok, {pos_integer(), non_neg_integer()}} | {error, term()}.
replay_refresh(Tx, Json) ->
    try json:decode(Json) of
        #{<<"account_id">> := AccountId, <<"issued_at">> := IssuedAt}
                when is_integer(AccountId), AccountId > 0,
                    is_integer(IssuedAt), IssuedAt >= 0 ->
            case active_account(Tx, AccountId) of
                %% 即使命令曾经成功，账号后来被停用也不能重放出新的可用凭证。
                true -> {ok, {AccountId, IssuedAt}};
                false -> invalid_refresh();
                {error, Reason} -> {error, Reason}
            end;
        _ -> {error, slg_account_error:new(internal, invalid_command_result)}
    catch
        _:_ -> {error, slg_account_error:new(internal, invalid_command_result)}
    end.

-spec revoke_refresh_tx(slg_store_api:tx(), binary(), binary(), binary(), binary()) ->
    {ok, pos_integer()} | {error, term()}.
revoke_refresh_tx(Tx, CommandId, CorrelationId, RequestHash, CurrentHash) ->
    InsertCommand = <<"INSERT INTO processed_commands "
        "(command_id, command_type, request_hash, expires_at) "
        "VALUES (?, 'account.logout', ?, DATE_ADD(UTC_TIMESTAMP(6), INTERVAL ? SECOND)) "
        "ON DUPLICATE KEY UPDATE command_id = VALUES(command_id)">>,
    Params = [CommandId, RequestHash, slg_account_config:refresh_token_ttl_seconds()],
    case slg_store_api:query(Tx, InsertCommand, Params) of
        ok -> resolve_logout(Tx, CommandId, CorrelationId, RequestHash, CurrentHash);
        {error, Reason} -> {error, Reason}
    end.

-spec resolve_logout(slg_store_api:tx(), binary(), binary(), binary(), binary()) ->
    {ok, pos_integer()} | {error, term()}.
resolve_logout(Tx, CommandId, CorrelationId, RequestHash, CurrentHash) ->
    Sql = <<"SELECT command_type, request_hash, CAST(result_payload AS CHAR) "
        "FROM processed_commands WHERE command_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [CommandId]) of
        {ok, _Columns, [[<<"account.logout">>, RequestHash, Result]]} ->
            case nullish(Result) of
                true -> execute_logout(Tx, CommandId, CorrelationId, CurrentHash);
                false -> existing_account_id(Result)
            end;
        {ok, _Columns, [_Other]} ->
            {error, slg_account_error:new(conflict, command_id_reused)};
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_account_error:new(internal, command_resolution_failed)}
    end.

-spec execute_logout(slg_store_api:tx(), binary(), binary(), binary()) ->
    {ok, pos_integer()} | {error, term()}.
execute_logout(Tx, CommandId, CorrelationId, CurrentHash) ->
    %% 即使令牌已经过期也允许显式撤销；只有不存在的令牌返回未认证。
    %% 行锁保证同一令牌的并发撤销最多产生一个 session.revoked 事件。
    Select = <<"SELECT account_id, revoked_at FROM refresh_tokens "
        "WHERE token_hash = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Select, [CurrentHash]) of
        {ok, _Columns, [[AccountId, RevokedAt]]} ->
            case nullish(RevokedAt) of
                true -> revoke_active_token(Tx, CommandId, CorrelationId,
                    CurrentHash, AccountId);
                false -> finish_logout_command(Tx, CommandId, AccountId)
            end;
        {ok, _Columns, []} -> invalid_refresh();
        {error, Reason} -> {error, Reason};
        _ -> {error, slg_account_error:new(internal, refresh_lookup_failed)}
    end.

-spec revoke_active_token(slg_store_api:tx(), binary(), binary(), binary(), pos_integer()) ->
    {ok, pos_integer()} | {error, term()}.
revoke_active_token(Tx, CommandId, CorrelationId, CurrentHash, AccountId) ->
    Update = <<"UPDATE refresh_tokens SET revoked_at = UTC_TIMESTAMP(6), "
        "last_used_at = UTC_TIMESTAMP(6) WHERE token_hash = ?">>,
    case slg_store_api:query(Tx, Update, [CurrentHash]) of
        ok ->
            Event = #{event_id => event_id(), aggregate_type => <<"account">>,
                aggregate_id => AccountId, event_type => <<"account.session.revoked">>,
                correlation_id => CorrelationId,
                payload => #{account_id => AccountId}, payload_version => 1},
            case slg_store_api:enqueue_outbox(Tx, Event) of
                ok -> finish_logout_command(Tx, CommandId, AccountId);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec finish_logout_command(slg_store_api:tx(), binary(), pos_integer()) ->
    {ok, pos_integer()} | {error, term()}.
finish_logout_command(Tx, CommandId, AccountId) ->
    Payload = iolist_to_binary(json:encode(#{account_id => AccountId})),
    Sql = <<"UPDATE processed_commands SET owner_id = ?, result_payload = ?, "
        "processed_at = UTC_TIMESTAMP(6) WHERE command_id = ?">>,
    case slg_store_api:query(Tx, Sql, [AccountId, Payload, CommandId]) of
        ok -> {ok, AccountId};
        {error, Reason} -> {error, Reason}
    end.

-spec active_account(slg_store_api:tx(), pos_integer()) -> boolean() | {error, term()}.
active_account(Tx, AccountId) ->
    %% 锁定账号行，使重放校验与运营停用操作线性化。
    case slg_store_api:query(Tx,
            <<"SELECT 1 FROM accounts WHERE id = ? AND status = 1 LIMIT 1 FOR UPDATE">>,
            [AccountId]) of
        {ok, _Columns, [[1]]} -> true;
        {ok, _Columns, []} -> false;
        {error, Reason} -> {error, Reason};
        _ -> false
    end.

-spec invalid_refresh() -> {error, map()}.
invalid_refresh() ->
    {error, slg_account_error:new(unauthenticated, invalid_refresh_token)}.

-spec invalid_credentials() -> {error, map()}.
invalid_credentials() ->
    {error, slg_account_error:new(unauthenticated, invalid_credentials)}.

-spec nullish(term()) -> boolean().
nullish(null) -> true;
nullish(undefined) -> true;
nullish(<<>>) -> true;
nullish(_) -> false.

-spec event_id() -> binary().
event_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).

-spec to_binary(binary() | list()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> list_to_binary(Value).
