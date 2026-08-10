-module(slg_account_real_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([registration_login_refresh_logout/1, http_and_binary_websocket_auth/1]).

-spec all() -> [atom()].
all() -> [registration_login_refresh_logout, http_and_binary_websocket_auth].

-spec init_per_suite(list()) -> list() | {skip, string()}.
init_per_suite(Config) ->
    case os:getenv("SLG_REAL_DB_TESTS") of
        "true" ->
            ok = ensure_loaded(slg_account),
            ok = ensure_loaded(slg_gateway),
            ok = application:set_env(slg_account, bcrypt_log_rounds, 4),
            ok = application:set_env(slg_account, jwt_secret,
                <<"real-test-jwt-secret-at-least-32-bytes-long">>),
            ok = application:set_env(slg_gateway, http_port, 0),
            {ok, _} = application:ensure_all_started(slg_account),
            true = slg_account_password_server:ready(),
            {ok, _} = application:ensure_all_started(slg_gateway),
            {ok, _} = application:ensure_all_started(inets),
            ok = wait_until(fun storage_ready/0, 10000),
            {ok, _} = slg_store_api:migrate(),
            Config;
        _ -> {skip, "set SLG_REAL_DB_TESTS=true to run account integration tests"}
    end.

-spec end_per_suite(list()) -> ok.
end_per_suite(_Config) ->
    _ = application:stop(slg_gateway),
    _ = application:stop(slg_account),
    ok.

-spec registration_login_refresh_logout(list()) -> ok.
registration_login_refresh_logout(_Config) ->
    {AccountName, CommandId} = unique_account("direct"),
    CorrelationId = unique_id("direct-correlation"),
    Password = <<"integration-password-123">>,
    Request = #{command_id => CommandId, correlation_id => CorrelationId,
        account_name => AccountName, password => Password},
    {ok, Registered} = slg_account_api:register(Request),
    {ok, Registered} = slg_account_api:register(Request),
    {error, #{class := conflict, code := command_id_reused}} =
        slg_account_api:register(Request#{account_name => <<"another_account">>}),
    {error, #{class := unauthenticated}} = slg_account_api:login(#{
        command_id => unique_id("bad-login-command"),
        correlation_id => unique_id("bad-login-correlation"),
        account_name => AccountName, password => <<"wrong-password">>}),
    LoginRequest = #{command_id => unique_id("login-command"),
        correlation_id => unique_id("login-correlation"),
        account_name => AccountName, password => Password},
    {ok, Login} = slg_account_api:login(LoginRequest),
    {ok, Login} = slg_account_api:login(LoginRequest),
    {ok, #{account_id := AccountId}} =
        slg_account_api:verify_access_token(maps:get(access_token, Login)),
    AccountId = maps:get(account_id, Registered),
    {ok, _OutboxColumns, [[CorrelationId]]} = slg_store_api:query(
        <<"SELECT correlation_id FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.registered'">>, [AccountId]),
    {ok, _SessionEventColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.session.created'">>, [AccountId]),
    OldRefresh = maps:get(refresh_token, Login),
    RefreshCommandId = unique_id("refresh-command"),
    RefreshRequest = #{command_id => RefreshCommandId,
        correlation_id => unique_id("refresh-correlation"), refresh_token => OldRefresh},
    {ok, Refreshed} = slg_account_api:refresh(RefreshRequest),
    {ok, Refreshed} = slg_account_api:refresh(RefreshRequest),
    true = OldRefresh =/= maps:get(refresh_token, Refreshed),
    {error, #{class := unauthenticated}} =
        slg_account_api:refresh(RefreshRequest#{command_id => unique_id("refresh-stale")}),
    ok = slg_store_api:query(<<"UPDATE accounts SET status = 0 WHERE id = ?">>, [AccountId]),
    {error, #{class := unauthenticated}} = slg_account_api:refresh(RefreshRequest),
    {error, #{class := unauthenticated}} = slg_account_api:refresh(#{
        command_id => unique_id("refresh-disabled"),
        correlation_id => unique_id("disabled-correlation"),
        refresh_token => maps:get(refresh_token, Refreshed)}),
    LogoutRequest = #{command_id => unique_id("logout-command"),
        correlation_id => unique_id("logout-correlation"),
        refresh_token => maps:get(refresh_token, Refreshed)},
    {ok, LoggedOut} = slg_account_api:logout(LogoutRequest),
    {ok, LoggedOut} = slg_account_api:logout(LogoutRequest),
    {ok, _EventColumns, [[1]]} = slg_store_api:query(
        <<"SELECT COUNT(*) FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.session.revoked'">>, [AccountId]),
    cleanup(AccountId, CommandId),
    ok.

-spec http_and_binary_websocket_auth(list()) -> ok.
http_and_binary_websocket_auth(_Config) ->
    {AccountName, CommandId} = unique_account("http"),
    Password = <<"http-integration-password-123">>,
    {ok, Port} = slg_gateway_http:port(),
    RegisterBody = json:encode(#{command_id => CommandId, account_name => AccountName,
        password => Password}),
    {200, _LiveJson} = get_json(Port, "/health/live"),
    {200, _ReadyJson} = get_json(Port, "/health/ready"),
    {201, RegisterJson} = post_json(Port, "/v1/accounts/register", RegisterBody),
    LoginBody = json:encode(#{command_id => unique_id("http-login"),
        account_name => AccountName, password => Password}),
    {200, LoginJson} = post_json(Port, "/v1/sessions", LoginBody),
    #{<<"data">> := #{<<"access_token">> := AccessToken,
        <<"refresh_token">> := RefreshToken}} = LoginJson,
    RefreshBody = json:encode(#{command_id => unique_id("http-refresh"),
        refresh_token => RefreshToken}),
    {200, #{<<"data">> := RefreshData}} =
        post_json(Port, "/v1/sessions/refresh", RefreshBody),
    {200, #{<<"data">> := RefreshData}} =
        post_json(Port, "/v1/sessions/refresh", RefreshBody),
    LogoutBody = json:encode(#{command_id => unique_id("http-logout"),
        refresh_token => maps:get(<<"refresh_token">>, RefreshData)}),
    {200, #{<<"data">> := LogoutData}} =
        delete_json(Port, "/v1/sessions/current", LogoutBody),
    {200, #{<<"data">> := LogoutData}} =
        delete_json(Port, "/v1/sessions/current", LogoutBody),
    ok = websocket_callback_auth(AccessToken),
    {ok, _Columns, [[AccountId]]} = slg_store_api:query(
        <<"SELECT id FROM accounts WHERE account_name = ?">>, [AccountName]),
    #{<<"correlation_id">> := RegistrationCorrelation} = RegisterJson,
    {ok, _OutboxColumns, [[RegistrationCorrelation]]} = slg_store_api:query(
        <<"SELECT correlation_id FROM outbox_events WHERE aggregate_type = 'account' "
            "AND aggregate_id = ? AND event_type = 'account.registered'">>, [AccountId]),
    cleanup(AccountId, CommandId),
    ok.

-spec websocket_callback_auth(binary()) -> ok.
websocket_callback_auth(AccessToken) ->
    {ok, AuthPayload} = slg_protocol_api:encode_payload(ws_auth_request,
        #{access_token => AccessToken}),
    {ok, Envelope} = slg_protocol_api:encode_envelope(#{
        message_type => slg_protocol_api:message_type(ws_auth_request),
        correlation_id => <<"ws-auth-correlation">>, payload => AuthPayload}),
    {[], State0} = slg_gateway_ws_handler:websocket_init(
        #{authenticated => false, account_id => 0, auth_timer => undefined}),
    {[{binary, Response}], State1 = #{authenticated := true, account_id := AccountId}} =
        slg_gateway_ws_handler:websocket_handle({binary, Envelope}, State0),
    true = AccountId > 0,
    {ok, ResponseEnvelope} = slg_protocol_api:decode_envelope(Response),
    {ok, #{authenticated := true, account_id := AccountId}} =
        slg_protocol_api:decode_payload(ws_auth_response, maps:get(payload, ResponseEnvelope)),
    ok = slg_gateway_ws_handler:terminate(normal, #{}, State1),
    ok.

-spec post_json(inet:port_number(), string(), iodata()) -> {integer(), map()}.
post_json(Port, Path, Body) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_Version, Status, _Reason}, _Headers, ResponseBody}} =
        httpc:request(post, {Url, [], "application/json", iolist_to_binary(Body)},
            [{timeout, 15000}], [{body_format, binary}]),
    {Status, json:decode(ResponseBody)}.

-spec delete_json(inet:port_number(), string(), iodata()) -> {integer(), map()}.
delete_json(Port, Path, Body) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_Version, Status, _Reason}, _Headers, ResponseBody}} =
        httpc:request(delete, {Url, [], "application/json", iolist_to_binary(Body)},
            [{timeout, 15000}], [{body_format, binary}]),
    {Status, json:decode(ResponseBody)}.

-spec get_json(inet:port_number(), string()) -> {integer(), map()}.
get_json(Port, Path) ->
    Url = "http://127.0.0.1:" ++ integer_to_list(Port) ++ Path,
    {ok, {{_Version, Status, _Reason}, _Headers, ResponseBody}} =
        httpc:request(get, {Url, []}, [{timeout, 15000}], [{body_format, binary}]),
    {Status, json:decode(ResponseBody)}.

-spec cleanup(pos_integer(), binary()) -> ok.
cleanup(AccountId, CommandId) ->
    ok = slg_store_api:query(<<"DELETE FROM outbox_events WHERE aggregate_type = 'account' "
        "AND aggregate_id = ?">>, [AccountId]),
    ok = slg_store_api:query(
        <<"DELETE FROM processed_commands WHERE owner_id = ? OR command_id = ?">>,
        [AccountId, CommandId]),
    ok = slg_store_api:query(<<"DELETE FROM accounts WHERE id = ?">>, [AccountId]),
    ok.

-spec unique_account(string()) -> {binary(), binary()}.
unique_account(Prefix) ->
    Unique = integer_to_binary(erlang:unique_integer([positive])),
    {iolist_to_binary([Prefix, $_, Unique]), iolist_to_binary([Prefix, $-, Unique, "-command"])}.

-spec unique_id(string()) -> binary().
unique_id(Prefix) ->
    Unique = integer_to_binary(erlang:unique_integer([positive])),
    iolist_to_binary([Prefix, $-, Unique]).

-spec ensure_loaded(atom()) -> ok.
ensure_loaded(Application) ->
    case application:load(Application) of
        ok -> ok;
        {error, {already_loaded, Application}} -> ok
    end.

-spec storage_ready() -> boolean().
storage_ready() ->
    Health = slg_store_pool:health(),
    maps:get(mysql_connections, Health, 0) =:= slg_store_config:mysql_pool_size() andalso
        maps:get(redis_connections, Health, 0) =:= slg_store_config:redis_pool_size().

-spec wait_until(fun(() -> boolean()), non_neg_integer()) -> ok | {error, timeout}.
wait_until(_Predicate, Remaining) when Remaining =< 0 -> {error, timeout};
wait_until(Predicate, Remaining) ->
    case Predicate() of
        true -> ok;
        false -> timer:sleep(100), wait_until(Predicate, Remaining - 100)
    end.
