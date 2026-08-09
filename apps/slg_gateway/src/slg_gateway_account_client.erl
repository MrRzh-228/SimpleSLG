-module(slg_gateway_account_client).

-export([register/1, login/1, refresh/1, verify_access_token/1, logic_nodes/0]).

-spec register(map()) -> {ok, map()} | {error, map()}.
register(Request) -> call(register, [Request]).

-spec login(map()) -> {ok, map()} | {error, map()}.
login(Request) -> call(login, [Request]).

-spec refresh(map()) -> {ok, map()} | {error, map()}.
refresh(Request) -> call(refresh, [Request]).

-spec verify_access_token(binary()) -> {ok, map()} | {error, map()}.
verify_access_token(Token) -> call(verify_access_token, [Token]).

-spec logic_nodes() -> [node()].
logic_nodes() -> lists:sort([Node || Node <- nodes(), is_logic_node(Node)]).

-spec call(atom(), [term()]) -> {ok, map()} | {error, map()}.
call(Function, Args) ->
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
            case replay_safe(Function) of
                true -> try_nodes(Ordered, Function, Args, PerNodeTimeout);
                false -> try_nodes(lists:sublist(Ordered, 1), Function, Args, PerNodeTimeout)
            end
    end.

-spec try_nodes([node()], atom(), [term()], pos_integer()) -> term().
try_nodes([], _Function, _Args, _Timeout) -> unavailable();
try_nodes([Node | Rest], Function, Args, Timeout) ->
    try erpc:call(Node, slg_account_api, Function, Args, Timeout) of
        Result -> Result
    catch
        _:_ -> try_nodes(Rest, Function, Args, Timeout)
    end.

-spec replay_safe(atom()) -> boolean().
replay_safe(register) -> true;
replay_safe(refresh) -> true;
replay_safe(verify_access_token) -> true;
replay_safe(_) -> false.

-spec rotate([term()], pos_integer()) -> [term()].
rotate(List, Index) ->
    {Before, FromIndex} = lists:split(Index - 1, List),
    FromIndex ++ Before.

-spec normalize(term()) -> {ok, map()} | {error, map()}.
normalize({ok, Value}) when is_map(Value) -> {ok, Value};
normalize({error, Error = #{class := _, code := _, retryable := Retryable}})
        when is_boolean(Retryable) -> {error, Error};
normalize(_Other) -> {error, #{class => internal, code => account_service_failure,
    retryable => false}}.

-spec is_logic_node(node()) -> boolean().
is_logic_node(Node) ->
    Name = atom_to_list(Node),
    lists:prefix("slg_logic_", Name) orelse lists:prefix("slg_all", Name).

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => retryable, code => account_service_unavailable,
    retryable => true}}.
