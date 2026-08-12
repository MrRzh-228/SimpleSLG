-module(slg_account_tests).

-include_lib("eunit/include/eunit.hrl").

validation_test() ->
    Request = #{command_id => <<"register-1234">>, correlation_id => <<"test-correlation">>,
        account_name => <<"Alice_01">>,
        password => <<"correct horse battery staple">>},
    {ok, Validated} = slg_account_validation:registration(Request),
    ?assertEqual(<<"alice_01">>, maps:get(account_name, Validated)),
    ?assertMatch({error, #{code := invalid_account_name}},
        slg_account_validation:login(Request#{account_name => <<"bad-name">>})),
    ?assertMatch({error, #{code := invalid_password}},
        slg_account_validation:login(Request#{password => <<"short">>})),
    ?assertMatch({error, #{code := invalid_command_id}},
        slg_account_validation:login(maps:remove(command_id, Request))),
    Logout = #{command_id => <<"logout-command-1">>, correlation_id => <<"logout-correlation">>,
        refresh_token => binary:copy(<<"r">>, 43)},
    ?assertMatch({ok, _}, slg_account_validation:logout(Logout)),
    ?assertMatch({error, #{code := invalid_refresh_token}},
        slg_account_validation:logout(Logout#{refresh_token => <<"short">>})).

crypto_test_() ->
    {setup,
        fun setup/0,
        fun cleanup/1,
        fun
        ({bcrypt_ready, _Started}) -> [
            ?_test(password_hash_and_verify()),
            ?_test(access_token_round_trip()),
            ?_test(refresh_tokens_are_opaque_and_hashed())
        ];
        ({bcrypt_unavailable, _Started}) -> [
            ?_test(password_service_fails_closed()),
            ?_test(access_token_round_trip()),
            ?_test(refresh_tokens_are_opaque_and_hashed())
        ]
        end}.

setup() ->
    ok = ensure_loaded(slg_core),
    ok = ensure_loaded(slg_account),
    ok = application:set_env(slg_core, game_config_file,
        filename:join([workspace_root(), "apps", "slg_core", "priv", "game.v1.json"])),
    ok = application:set_env(slg_account, bcrypt_log_rounds, 4),
    ok = application:set_env(slg_account, jwt_secret,
        <<"unit-test-jwt-secret-at-least-32-bytes-long">>),
    {ok, Started} = application:ensure_all_started(slg_account),
    case slg_account_password_server:ready() of
        true -> {bcrypt_ready, Started};
        false -> {bcrypt_unavailable, Started}
    end.

cleanup({_Status, Started}) ->
    lists:foreach(fun application:stop/1, lists:reverse(Started)),
    ok.

ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

workspace_root() ->
    find_workspace_root(filename:dirname(code:which(?MODULE))).

-spec find_workspace_root(file:filename_all()) -> file:filename_all().
find_workspace_root(Directory) ->
    case filelib:is_regular(filename:join(Directory, "rebar.config")) of
        true -> Directory;
        false -> find_workspace_root(filename:dirname(Directory))
    end.

password_hash_and_verify() ->
    Password = <<"valid-password-123">>,
    {ok, Hash} = slg_account_password:hash(Password),
    ?assertNotEqual(Password, Hash),
    ?assert(slg_account_password:verify(Password, Hash)),
    ?assertNot(slg_account_password:verify(<<"wrong-password">>, Hash)).

password_service_fails_closed() ->
    ?assertNot(slg_account_password:ready()),
    ?assertMatch({error, #{code := password_service_unavailable, retryable := true}},
        slg_account_password:hash(<<"valid-password-123">>)).

access_token_round_trip() ->
    {ok, Issued} = slg_account_token:issue_access(42),
    Token = maps:get(access_token, Issued),
    ?assertMatch({ok, #{account_id := 42}}, slg_account_token:verify(Token)),
    [Header, Payload, Signature] = binary:split(Token, <<".">>, [global]),
    <<First, SignatureRest/binary>> = Signature,
    Replacement = case First of $A -> $B; _ -> $A end,
    Tampered = <<Header/binary, $., Payload/binary, $., Replacement, SignatureRest/binary>>,
    ?assertMatch({error, #{code := invalid_access_token}}, slg_account_token:verify(Tampered)).

refresh_tokens_are_opaque_and_hashed() ->
    {ok, {First, FirstHash}} = slg_account_token:login_refresh(<<"login-command-1">>, 42),
    {ok, {Second, SecondHash}} = slg_account_token:login_refresh(<<"login-command-2">>, 42),
    ?assertNotEqual(First, Second),
    ?assertEqual(32, byte_size(FirstHash)),
    ?assertNotEqual(FirstHash, SecondHash),
    ?assertEqual(FirstHash, slg_account_token:refresh_hash(First)),
    {ok, RefreshRequestHash} = slg_account_token:refresh_request_hash(First),
    {ok, LogoutRequestHash} = slg_account_token:logout_request_hash(First),
    ?assertNotEqual(RefreshRequestHash, LogoutRequestHash),
    {ok, {First, FirstHash}} = slg_account_token:login_refresh(<<"login-command-1">>, 42).
