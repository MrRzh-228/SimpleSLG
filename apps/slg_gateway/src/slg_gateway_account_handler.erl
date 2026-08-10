-module(slg_gateway_account_handler).
-behaviour(cowboy_handler).

%% @doc 注册、登录、刷新令牌和注销的 HTTP 边界。
%% 本层只负责输入上限、关联 ID、错误到 HTTP 的映射和准入控制，不承载账号规则。

-export([init/2]).

-define(MAX_BODY_BYTES, 16384).

init(Req0, Action) ->
    %% 整个请求只解析/生成一次 correlation_id，响应与注册 Outbox 使用同一个值。
    CorrelationId = correlation_id(Req0),
    case cowboy_req:method(Req0) =:= expected_method(Action) of
        true ->
            handle_request(Req0, Action, CorrelationId);
        false -> respond_error(405, method_not_allowed, false, Req0, Action, CorrelationId)
    end.

-spec handle_request(cowboy_req:req(), register | login | refresh | logout, binary()) ->
    {ok, cowboy_req:req(), atom()}.
handle_request(Req0, Action, CorrelationId) ->
    case is_json(Req0) of
        false -> respond_error(415, invalid_content_type, false, Req0, Action, CorrelationId);
        true ->
            case read_body(Req0) of
                {ok, Body, Req1} -> decode_and_call(Body, Req1, Action, CorrelationId);
                {error, too_large, Req1} ->
                    respond_error(413, request_too_large, false, Req1, Action, CorrelationId)
            end
    end.

-spec decode_and_call(binary(), cowboy_req:req(), atom(), binary()) ->
    {ok, cowboy_req:req(), atom()}.
decode_and_call(Body, Req, Action, CorrelationId) ->
    Decoded = try {ok, json:decode(Body)} catch _:_ -> error end,
    case Decoded of
        {ok, Json} when is_map(Json) ->
            Request = request(Action, Json, CorrelationId),
            %% 在调用 logic 节点前限流，防止慢 bcrypt/数据库把 Gateway mailbox 和内存拖垮。
            Result = slg_gateway_auth_limiter:run(fun() -> invoke(Action, Request) end),
            respond(Result, Req, Action, CorrelationId);
        _ -> respond_error(400, invalid_json, false, Req, Action, CorrelationId)
    end.

-spec request(atom(), map(), binary()) -> map().
request(register, Json, CorrelationId) -> #{
    command_id => maps:get(<<"command_id">>, Json, undefined),
    correlation_id => CorrelationId,
    account_name => maps:get(<<"account_name">>, Json, undefined),
    password => maps:get(<<"password">>, Json, undefined)};
request(login, Json, CorrelationId) -> #{
    command_id => maps:get(<<"command_id">>, Json, undefined),
    correlation_id => CorrelationId,
    account_name => maps:get(<<"account_name">>, Json, undefined),
    password => maps:get(<<"password">>, Json, undefined)};
request(refresh, Json, CorrelationId) -> #{
    command_id => maps:get(<<"command_id">>, Json, undefined),
    correlation_id => CorrelationId,
    refresh_token => maps:get(<<"refresh_token">>, Json, undefined)};
request(logout, Json, CorrelationId) -> #{
    command_id => maps:get(<<"command_id">>, Json, undefined),
    correlation_id => CorrelationId,
    refresh_token => maps:get(<<"refresh_token">>, Json, undefined)}.

-spec invoke(atom(), map()) -> term().
invoke(register, Request) -> slg_gateway_account_client:register(Request);
invoke(login, Request) -> slg_gateway_account_client:login(Request);
invoke(refresh, Request) -> slg_gateway_account_client:refresh(Request);
invoke(logout, Request) -> slg_gateway_account_client:logout(Request).

-spec respond(term(), cowboy_req:req(), atom(), binary()) -> {ok, cowboy_req:req(), atom()}.
respond({ok, Data}, Req0, Action, CorrelationId) ->
    Body = iolist_to_binary(json:encode(#{schema_version => 1,
        correlation_id => CorrelationId, ok => true, data => Data})),
    Req = cowboy_req:reply(success_status(Action, Data), response_headers(CorrelationId), Body, Req0),
    {ok, Req, Action};
respond({error, Error}, Req, Action, CorrelationId) ->
    respond_error(error_status(Error), maps:get(code, Error, internal_error),
        maps:get(retryable, Error, false), Req, Action, CorrelationId);
respond(_Other, Req, Action, CorrelationId) ->
    respond_error(500, internal_error, false, Req, Action, CorrelationId).

-spec respond_error(pos_integer(), atom(), boolean(), cowboy_req:req(), atom(), binary()) ->
    {ok, cowboy_req:req(), atom()}.
respond_error(Status, Code, Retryable, Req0, Action, CorrelationId) ->
    Body = iolist_to_binary(json:encode(#{schema_version => 1,
        correlation_id => CorrelationId, ok => false,
        error => #{code => atom_to_binary(Code), retryable => Retryable}})),
    Extra = case Status of
        405 -> #{<<"allow">> => expected_method(Action)};
        _ -> #{}
    end,
    Req = cowboy_req:reply(Status, maps:merge(response_headers(CorrelationId), Extra), Body, Req0),
    {ok, Req, Action}.

-spec read_body(cowboy_req:req()) -> {ok, binary(), cowboy_req:req()} |
    {error, too_large, cowboy_req:req()}.
read_body(Req0) ->
    %% Cowboy 分块读取一旦返回 more 即拒绝，确保累计请求体不会突破 16 KiB。
    case cowboy_req:read_body(Req0, #{length => ?MAX_BODY_BYTES, period => 5000}) of
        {ok, Body, Req} -> {ok, Body, Req};
        {more, _Partial, Req} -> {error, too_large, Req}
    end.

-spec is_json(cowboy_req:req()) -> boolean().
is_json(Req) ->
    case cowboy_req:header(<<"content-type">>, Req) of
        ContentType when is_binary(ContentType) ->
            [MediaType | _] = binary:split(string:lowercase(ContentType), <<";">>, [global]),
            string:trim(MediaType) =:= <<"application/json">>;
        _ -> false
    end.

-spec success_status(atom(), map()) -> 200 | 201 | 202.
success_status(register, #{registration_status := pending}) -> 202;
success_status(register, #{registration_status := failed}) -> 202;
success_status(register, _Data) -> 201;
success_status(_Action, _Data) -> 200.

-spec expected_method(atom()) -> binary().
expected_method(logout) -> <<"DELETE">>;
expected_method(_) -> <<"POST">>.

-spec error_status(map()) -> pos_integer().
error_status(#{class := validation}) -> 400;
error_status(#{class := unauthenticated}) -> 401;
error_status(#{class := forbidden}) -> 403;
error_status(#{class := conflict}) -> 409;
error_status(#{retryable := true}) -> 503;
error_status(_) -> 500.

-spec response_headers(binary()) -> map().
response_headers(CorrelationId) -> #{<<"content-type">> => <<"application/json">>,
    <<"cache-control">> => <<"no-store">>,
    <<"x-slg-schema-version">> => <<"1">>,
    <<"x-correlation-id">> => CorrelationId}.

-spec correlation_id(cowboy_req:req()) -> binary().
correlation_id(Req) ->
    %% 仅允许日志和协议安全的有限字符；非法客户端值由服务端重新生成而不回显。
    case cowboy_req:header(<<"x-correlation-id">>, Req) of
        Value when is_binary(Value), byte_size(Value) > 0, byte_size(Value) =< 64 ->
            case re:run(Value, <<"^[A-Za-z0-9._:-]+$">>, [{capture, none}]) of
                match -> Value;
                nomatch -> generated_correlation_id()
            end;
        _ -> generated_correlation_id()
    end.

-spec generated_correlation_id() -> binary().
generated_correlation_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).
