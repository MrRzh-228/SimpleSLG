-module(slg_account_api).

%% @doc 账号领域的稳定公开 facade；Gateway 只能通过本模块进入认证用例。

-export([health/0, register/1, registration_status/1, login/1, refresh/1,
    logout/1, verify_access_token/1]).

-spec health() -> map().
health() ->
    Storage = slg_store_api:health(),
    PasswordReady = slg_account_password_server:ready(),
    PlayerReady = lists:member(node(), slg_core_api:service_nodes(player)),
    (slg_core_api:health())#{application => slg_account,
        password_service_ready => PasswordReady,
        player_service_ready => PlayerReady,
        storage => Storage,
        ready => PasswordReady andalso PlayerReady andalso maps:get(ready, Storage, false)}.

-spec register(map()) -> {ok, map()} | {error, map()}.
register(Request) -> slg_account_service:register(Request).

-spec registration_status(binary()) -> {ok, map()} | {error, map()}.
registration_status(RegistrationId) -> slg_account_service:registration_status(RegistrationId).

-spec login(map()) -> {ok, map()} | {error, map()}.
login(Request) -> slg_account_service:login(Request).

-spec refresh(map()) -> {ok, map()} | {error, map()}.
refresh(Request) -> slg_account_service:refresh(Request).

-spec logout(map()) -> {ok, map()} | {error, map()}.
logout(Request) -> slg_account_service:logout(Request).

-spec verify_access_token(binary()) -> {ok, map()} | {error, map()}.
verify_access_token(Token) -> slg_account_token:verify(Token).
