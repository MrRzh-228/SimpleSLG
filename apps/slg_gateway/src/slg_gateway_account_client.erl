-module(slg_gateway_account_client).

%% @doc Gateway 到账号领域的本地/跨节点调用适配器。
%% 只依赖 slg_account_api facade，并把节点退出、超时和异常收敛为稳定错误。

-export([register/1, registration_status/1, login/1, refresh/1, logout/1, verify_access_token/1,
    health/0, logic_nodes/0]).

-spec register(map()) -> {ok, map()} | {error, map()}.
register(Request) -> call(register, [Request]).

-spec registration_status(binary()) -> {ok, map()} | {error, map()}.
registration_status(RegistrationId) -> call(registration_status, [RegistrationId]).

-spec login(map()) -> {ok, map()} | {error, map()}.
login(Request) -> call(login, [Request]).

-spec refresh(map()) -> {ok, map()} | {error, map()}.
refresh(Request) -> call(refresh, [Request]).

-spec logout(map()) -> {ok, map()} | {error, map()}.
logout(Request) -> call(logout, [Request]).

-spec verify_access_token(binary()) -> {ok, map()} | {error, map()}.
verify_access_token(Token) -> call(verify_access_token, [Token]).

-spec health() -> {ok, map()} | {error, map()}.
health() -> call(health, []).

-spec logic_nodes() -> [node()].
logic_nodes() -> slg_core_api:service_nodes(account).

-spec call(atom(), [term()]) -> {ok, map()} | {error, map()}.
call(Function, Args) ->
    %% all-in-one release 可直接本地调用；独立 Gateway 则选择已连接的 logic 节点。
    Result = case whereis(slg_account_sup) of
        Pid when is_pid(Pid) -> safe_local_call(Function, Args);
        undefined -> safe_remote_call(Function, Args)
    end,
    normalize(Result).

-spec safe_local_call(atom(), [term()]) -> term().
safe_local_call(Function, Args) ->
    try apply(slg_account_api, Function, Args)
    catch _:_ -> unavailable()
    end.

-spec safe_remote_call(atom(), [term()]) -> term().
safe_remote_call(Function, Args) ->
    case logic_nodes() of
        [] -> unavailable();
        Nodes ->
            Index = erlang:phash2({self(), erlang:monotonic_time()}, length(Nodes)) + 1,
            Ordered = rotate(Nodes, Index),
            PerNodeTimeout = max(100,
                slg_gateway_config:account_call_timeout_ms() div length(Ordered)),
            %% 所有对外账号命令都具备持久 command_id 或只读语义，可在响应丢失后换节点重试。
            try_nodes(Ordered, Function, Args, PerNodeTimeout)
    end.

-spec try_nodes([node()], atom(), [term()], pos_integer()) -> term().
try_nodes([], _Function, _Args, _Timeout) -> unavailable();
try_nodes([Node | Rest], Function, Args, Timeout) ->
    %% 每次重试保留原参数，尤其不能替换 register/refresh 的 command_id。
    try erpc:call(Node, slg_account_api, Function, Args, Timeout) of
        Result -> Result
    catch
        _:_ -> try_nodes(Rest, Function, Args, Timeout)
    end.

-spec rotate([term()], pos_integer()) -> [term()].
rotate(List, Index) ->
    {Before, FromIndex} = lists:split(Index - 1, List),
    FromIndex ++ Before.

-spec normalize(term()) -> {ok, map()} | {error, map()}.
normalize({ok, Value}) when is_map(Value) -> {ok, Value};
normalize(Value) when is_map(Value) -> {ok, Value};
normalize({error, Error = #{class := _, code := _, retryable := Retryable}})
        when is_boolean(Retryable) -> {error, Error};
normalize(_Other) -> {error, #{class => internal, code => account_service_failure,
    retryable => false}}.

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => retryable, code => account_service_unavailable,
    retryable => true}}.
