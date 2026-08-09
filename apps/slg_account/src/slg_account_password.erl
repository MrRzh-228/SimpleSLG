-module(slg_account_password).

%% @doc bcrypt 密码适配层。密码只以带独立 salt 的 hash 落库，任何 NIF 异常都失败关闭。

-export([ready/0, hash/1, verify/2, burn/1]).

-spec ready() -> boolean().
ready() -> slg_account_password_server:ready().

-spec hash(binary()) -> {ok, binary()} | {error, map()}.
hash(Password) ->
    case slg_account_password_server:ready() of
        true ->
            try
                {ok, Salt} = bcrypt:gen_salt(slg_account_config:bcrypt_log_rounds()),
                case bcrypt:hashpw(Password, Salt) of
                    {ok, Value} -> {ok, list_to_binary(Value)};
                    {error, _} -> unavailable()
                end
            catch
                _:_ -> unavailable()
            end;
        false -> unavailable()
    end.

-spec verify(binary(), binary()) -> boolean().
verify(Password, StoredHash) ->
    case slg_account_password_server:ready() of
        true ->
            try bcrypt:hashpw(Password, binary_to_list(StoredHash)) of
                %% 使用常量时间比较，避免普通二进制比较暴露前缀匹配时序。
                {ok, Candidate} -> crypto:hash_equals(list_to_binary(Candidate), StoredHash);
                {error, _} -> false
            catch
                _:_ -> false
            end;
        false -> false
    end.

-spec burn(binary()) -> ok.
burn(Password) ->
    _ = try slg_account_password_server:dummy_hash() of
        {ok, DummyHash} -> verify(Password, DummyHash);
        {error, unavailable} -> false
    catch
        exit:_ -> false
    end,
    ok.

-spec unavailable() -> {error, map()}.
unavailable() -> {error, slg_account_error:new(retryable, password_service_unavailable, true)}.
