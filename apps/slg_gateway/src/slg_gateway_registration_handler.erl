-module(slg_gateway_registration_handler).
-behaviour(cowboy_handler).

%% @doc 注册 Saga 只读查询边界；返回公开状态和角色摘要，不暴露密码、数据库错误或内部步骤 term。

-export([init/2]).

init(Req0, State) ->
    CorrelationId = correlation_id(Req0),
    case cowboy_req:method(Req0) of
        <<"GET">> -> respond(slg_gateway_account_client:registration_status(
            cowboy_req:binding(id, Req0)), Req0, State, CorrelationId);
        _ -> respond_error(405, method_not_allowed, false, Req0, State, CorrelationId)
    end.

-spec respond(term(), cowboy_req:req(), term(), binary()) ->
    {ok, cowboy_req:req(), term()}.
respond({ok, Data}, Req0, State, CorrelationId) ->
    Body = iolist_to_binary(json:encode(#{schema_version => 1,
        correlation_id => CorrelationId, ok => true, data => Data})),
    Req = cowboy_req:reply(200, headers(CorrelationId), Body, Req0),
    {ok, Req, State};
respond({error, Error}, Req, State, CorrelationId) ->
    respond_error(error_status(Error), maps:get(code, Error, internal_error),
        maps:get(retryable, Error, false), Req, State, CorrelationId).

-spec respond_error(pos_integer(), atom(), boolean(), cowboy_req:req(), term(), binary()) ->
    {ok, cowboy_req:req(), term()}.
respond_error(Status, Code, Retryable, Req0, State, CorrelationId) ->
    Body = iolist_to_binary(json:encode(#{schema_version => 1,
        correlation_id => CorrelationId, ok => false,
        error => #{code => atom_to_binary(Code), retryable => Retryable}})),
    Extra = case Status of 405 -> #{<<"allow">> => <<"GET">>}; _ -> #{} end,
    Req = cowboy_req:reply(Status, maps:merge(headers(CorrelationId), Extra), Body, Req0),
    {ok, Req, State}.

-spec error_status(map()) -> pos_integer().
error_status(#{class := validation, code := registration_not_found}) -> 404;
error_status(#{class := validation}) -> 400;
error_status(#{class := conflict}) -> 409;
error_status(#{retryable := true}) -> 503;
error_status(_) -> 500.

-spec headers(binary()) -> map().
headers(CorrelationId) -> #{<<"content-type">> => <<"application/json">>,
    <<"cache-control">> => <<"no-store">>, <<"x-slg-schema-version">> => <<"1">>,
    <<"x-correlation-id">> => CorrelationId}.

-spec correlation_id(cowboy_req:req()) -> binary().
correlation_id(Req) ->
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
