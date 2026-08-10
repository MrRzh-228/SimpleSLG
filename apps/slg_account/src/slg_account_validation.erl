-module(slg_account_validation).

%% @doc 账号 HTTP/跨节点命令的纯校验层。
%% command_id 与 correlation_id 只接受有限 ASCII 字符，避免无界字段和日志/协议注入。

-export([registration/1, login/1, refresh/1, logout/1]).

-spec registration(term()) -> {ok, map()} | {error, map()}.
registration(Request) when is_map(Request) ->
    case {command_id(Request), correlation_id(Request), account_name(Request), password(Request)} of
        {{ok, CommandId}, {ok, CorrelationId}, {ok, AccountName}, {ok, Password}} ->
            {ok, #{command_id => CommandId, correlation_id => CorrelationId,
                account_name => AccountName, password => Password}};
        {{error, Code}, _, _, _} -> invalid(Code);
        {_, {error, Code}, _, _} -> invalid(Code);
        {_, _, {error, Code}, _} -> invalid(Code);
        {_, _, _, {error, Code}} -> invalid(Code)
    end;
registration(_Request) -> invalid(invalid_request).

-spec login(term()) -> {ok, map()} | {error, map()}.
login(Request) when is_map(Request) ->
    case {command_id(Request), correlation_id(Request), account_name(Request), password(Request)} of
        {{ok, CommandId}, {ok, CorrelationId}, {ok, AccountName}, {ok, Password}} ->
            {ok, #{command_id => CommandId, correlation_id => CorrelationId,
                account_name => AccountName, password => Password}};
        {{error, Code}, _, _, _} -> invalid(Code);
        {_, {error, Code}, _, _} -> invalid(Code);
        {_, _, {error, Code}, _} -> invalid(Code);
        {_, _, _, {error, Code}} -> invalid(Code)
    end;
login(_Request) -> invalid(invalid_request).

-spec refresh(term()) -> {ok, map()} | {error, map()}.
refresh(Request) when is_map(Request) ->
    case {command_id(Request), correlation_id(Request), refresh_token(Request)} of
        {{ok, CommandId}, {ok, CorrelationId}, {ok, Token}} ->
            {ok, #{command_id => CommandId, correlation_id => CorrelationId,
                refresh_token => Token}};
        {{error, Code}, _, _} -> invalid(Code);
        {_, {error, Code}, _} -> invalid(Code);
        {_, _, {error, Code}} -> invalid(Code)
    end;
refresh(_Request) -> invalid(invalid_request).

-spec logout(term()) -> {ok, map()} | {error, map()}.
logout(Request) -> refresh(Request).

-spec command_id(map()) -> {ok, binary()} | {error, atom()}.
command_id(Request) ->
    case maps:get(command_id, Request, undefined) of
        Value when is_binary(Value), byte_size(Value) >= 8, byte_size(Value) =< 64 ->
            case re:run(Value, <<"^[A-Za-z0-9._:-]+$">>, [{capture, none}]) of
                match -> {ok, Value};
                nomatch -> {error, invalid_command_id}
            end;
        _ -> {error, invalid_command_id}
    end.

-spec correlation_id(map()) -> {ok, binary()} | {error, atom()}.
correlation_id(Request) ->
    case maps:get(correlation_id, Request, undefined) of
        Value when is_binary(Value), byte_size(Value) > 0, byte_size(Value) =< 64 ->
            case re:run(Value, <<"^[A-Za-z0-9._:-]+$">>, [{capture, none}]) of
                match -> {ok, Value};
                nomatch -> {error, invalid_correlation_id}
            end;
        _ -> {error, invalid_correlation_id}
    end.

-spec refresh_token(map()) -> {ok, binary()} | {error, atom()}.
refresh_token(Request) ->
    case maps:get(refresh_token, Request, undefined) of
        Token when is_binary(Token), byte_size(Token) >= 32, byte_size(Token) =< 128 -> {ok, Token};
        _ -> {error, invalid_refresh_token}
    end.

-spec account_name(map()) -> {ok, binary()} | {error, atom()}.
account_name(Request) ->
    case maps:get(account_name, Request, undefined) of
        Value when is_binary(Value) ->
            %% 唯一键使用统一小写形式，避免客户端大小写差异绕过账号唯一性。
            Normalized = string:lowercase(Value),
            case byte_size(Normalized) >= 3 andalso byte_size(Normalized) =< 32 andalso
                    re:run(Normalized, <<"^[a-z0-9_]+$">>, [{capture, none}]) =:= match of
                true -> {ok, Normalized};
                false -> {error, invalid_account_name}
            end;
        _ -> {error, invalid_account_name}
    end.

-spec password(map()) -> {ok, binary()} | {error, atom()}.
password(Request) ->
    case maps:get(password, Request, undefined) of
        Value when is_binary(Value), byte_size(Value) >= 8, byte_size(Value) =< 128 -> {ok, Value};
        _ -> {error, invalid_password}
    end.

-spec invalid(atom()) -> {error, map()}.
invalid(Code) -> {error, slg_account_error:new(validation, Code)}.
