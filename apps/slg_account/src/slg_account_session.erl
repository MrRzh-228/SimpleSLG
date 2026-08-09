-module(slg_account_session).

-export([create/1, rotate/2]).

-spec create(pos_integer()) -> {ok, map()} | {error, map()}.
create(AccountId) ->
    case slg_account_token:issue_access(AccountId) of
        {ok, Access} ->
            {RefreshToken, RefreshHash} = slg_account_token:new_refresh(),
            case slg_account_repository:create_refresh(AccountId, RefreshHash) of
                ok -> {ok, Access#{refresh_token => RefreshToken}};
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
