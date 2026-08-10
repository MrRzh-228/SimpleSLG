-module(slg_account_session).

%% @doc 组合 Access/Refresh Token 并保证“先持久化、后响应”。
%% 客户端未收到登录或刷新响应时可携带原 command_id 重试，不会重复创建或撤销令牌。

-export([create/4, rotate/2]).

-spec create(binary(), binary(), binary(), pos_integer()) -> {ok, map()} | {error, map()}.
create(CommandId, CorrelationId, RequestHash, AccountId) ->
    case slg_account_token:login_refresh(CommandId, AccountId) of
        {ok, {RefreshToken, RefreshHash}} ->
            ProposedIssuedAt = erlang:system_time(second),
            case slg_account_repository:create_session(CommandId, CorrelationId,
                    RequestHash, AccountId, RefreshHash, ProposedIssuedAt) of
                {ok, IssuedAt} ->
                    issue_replayed_access(AccountId, CommandId, IssuedAt, RefreshToken);
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec rotate(binary(), binary()) -> {ok, map()} | {error, map()}.
rotate(CommandId, CurrentToken) ->
    CurrentHash = slg_account_token:refresh_hash(CurrentToken),
    case {slg_account_token:refresh_request_hash(CurrentToken),
            slg_account_token:replacement_refresh(CommandId, CurrentHash)} of
        {{ok, RequestHash}, {ok, {ReplacementToken, ReplacementHash}}} ->
            rotate_command(CommandId, RequestHash, CurrentHash,
                ReplacementToken, ReplacementHash);
        {{error, Reason}, _} -> {error, Reason};
        {_, {error, Reason}} -> {error, Reason}
    end.

-spec rotate_command(binary(), binary(), binary(), binary(), binary()) ->
    {ok, map()} | {error, map()}.
rotate_command(CommandId, RequestHash, CurrentHash, ReplacementToken, ReplacementHash) ->
    ProposedIssuedAt = erlang:system_time(second),
    case slg_account_repository:rotate_refresh(CommandId, RequestHash, CurrentHash,
            ReplacementHash, ProposedIssuedAt) of
        {ok, AccountId, IssuedAt} ->
            %% repository 在首次执行时持久化 IssuedAt；重放使用同一时间和 command_id 重建原响应。
            issue_replayed_access(AccountId, CommandId, IssuedAt, ReplacementToken);
        {error, Reason} -> {error, Reason}
    end.

-spec issue_replayed_access(pos_integer(), binary(), non_neg_integer(), binary()) ->
    {ok, map()} | {error, map()}.
issue_replayed_access(AccountId, CommandId, IssuedAt, ReplacementToken) ->
    case slg_account_token:issue_access_for_command(AccountId, CommandId, IssuedAt) of
        {ok, Access} -> {ok, Access#{refresh_token => ReplacementToken}};
        {error, Reason} -> {error, Reason}
    end.
