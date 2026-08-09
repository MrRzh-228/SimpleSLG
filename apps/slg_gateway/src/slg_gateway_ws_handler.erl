-module(slg_gateway_ws_handler).
-behaviour(cowboy_websocket).

%% @doc 二进制 Protobuf WebSocket 会话边界。
%% 连接进程只保存认证后的 account_id，不保存权威玩家状态；断线不会撤销已提交领域命令。

-export([init/2, websocket_init/1, websocket_handle/2, websocket_info/2, terminate/3]).

-define(CLOSE_POLICY, 1008).
-define(CLOSE_UNSUPPORTED, 1003).

init(Req, _Options) ->
    State = #{authenticated => false, account_id => 0, auth_timer => undefined},
    %% 帧大小与协议层保持 64 KiB 上限，文本帧一律拒绝，避免双协议解析面。
    WsOptions = #{idle_timeout => slg_gateway_config:websocket_idle_timeout_ms(),
        max_frame_size => 65536, validate_utf8 => true},
    {cowboy_websocket, Req, State, WsOptions}.

websocket_init(State) ->
    %% 新连接必须在有限时间内完成认证，防止匿名连接长期占用 socket。
    Timer = erlang:send_after(slg_gateway_config:websocket_auth_timeout_ms(), self(), auth_timeout),
    {[], State#{auth_timer := Timer}}.

websocket_handle({binary, Binary}, State = #{authenticated := false}) ->
    authenticate(Binary, State);
websocket_handle({binary, Binary}, State = #{authenticated := true}) ->
    handle_authenticated(Binary, State);
websocket_handle({text, _Text}, State) ->
    {[{close, ?CLOSE_UNSUPPORTED, <<"binary protobuf required">>}], State};
websocket_handle(ping, State) -> {[], State};
websocket_handle({ping, Payload}, State) -> {[{pong, Payload}], State};
websocket_handle(_Frame, State) -> {[], State}.

websocket_info(auth_timeout, State = #{authenticated := false}) ->
    {[{close, ?CLOSE_POLICY, <<"authentication timeout">>}], State};
websocket_info(auth_timeout, State) -> {[], State};
websocket_info(_Info, State) -> {[], State}.

terminate(_Reason, _Req, State) ->
    cancel_timer(maps:get(auth_timer, State, undefined)),
    ok.

-spec authenticate(binary(), map()) -> {cowboy_websocket:commands(), map()}.
authenticate(Binary, State) ->
    %% 认证前只接受 ws.auth.request.v1，其他合法消息也按策略错误关闭连接。
    case slg_protocol_api:decode_envelope(Binary) of
        {ok, Envelope = #{message_type := <<"ws.auth.request.v1">>, payload := Payload}} ->
            case slg_protocol_api:decode_payload(ws_auth_request, Payload) of
                {ok, #{access_token := Token}} when is_binary(Token), byte_size(Token) > 0 ->
                    verify_token(Token, Envelope, State);
                _ -> auth_failure(invalid_auth_payload, false, Envelope, State)
            end;
        {ok, Envelope} -> auth_failure(authentication_required, false, Envelope, State);
        {error, _} ->
            {[{close, ?CLOSE_POLICY, <<"invalid protobuf envelope">>}], State}
    end.

-spec verify_token(binary(), map(), map()) -> {cowboy_websocket:commands(), map()}.
verify_token(Token, Envelope, State) ->
    Result = slg_gateway_auth_limiter:run(fun() ->
        slg_gateway_account_client:verify_access_token(Token)
    end),
    case Result of
        {ok, #{account_id := AccountId}} ->
            cancel_timer(maps:get(auth_timer, State)),
            Payload = #{authenticated => true, account_id => AccountId,
                error_code => <<>>, retryable => false},
            Response = response(ws_auth_response, Envelope, AccountId, Payload),
            {[{binary, Response}], State#{authenticated := true,
                account_id := AccountId, auth_timer := undefined}};
        {error, Error} ->
            auth_failure(maps:get(code, Error, invalid_access_token),
                maps:get(retryable, Error, false), Envelope, State)
    end.

-spec auth_failure(atom(), boolean(), map(), map()) -> {cowboy_websocket:commands(), map()}.
auth_failure(Code, Retryable, Envelope, State) ->
    Payload = #{authenticated => false, account_id => 0,
        error_code => atom_to_binary(Code), retryable => Retryable},
    Response = response(ws_auth_response, Envelope, 0, Payload),
    {[{binary, Response}, {close, ?CLOSE_POLICY, <<"authentication failed">>}], State}.

-spec handle_authenticated(binary(), map()) -> {cowboy_websocket:commands(), map()}.
handle_authenticated(Binary, State = #{account_id := AccountId}) ->
    case slg_protocol_api:decode_envelope(Binary) of
        {ok, Envelope = #{message_type := <<"ping.request.v1">>, payload := Payload}} ->
            case slg_protocol_api:decode_payload(ping_request, Payload) of
                {ok, Ping} ->
                    Pong = #{client_time_ms => maps:get(client_time_ms, Ping, 0),
                        server_time_ms => erlang:system_time(millisecond)},
                    Response = response(pong_response, Envelope, AccountId, Pong),
                    {[{binary, Response}], State};
                {error, _} -> protocol_error(invalid_ping_payload, Envelope, State)
            end;
        {ok, Envelope} -> protocol_error(unknown_message_type, Envelope, State);
        {error, _} -> {[{close, ?CLOSE_POLICY, <<"invalid protobuf envelope">>}], State}
    end.

-spec protocol_error(atom(), map(), map()) -> {cowboy_websocket:commands(), map()}.
protocol_error(Code, Envelope, State = #{account_id := AccountId}) ->
    Payload = #{error_code => atom_to_binary(Code), retryable => false},
    Response = response(error_response, Envelope, AccountId, Payload),
    {[{binary, Response}], State}.

-spec response(atom(), map(), non_neg_integer(), map()) -> binary().
response(Type, RequestEnvelope, ActorId, PayloadMap) ->
    {ok, Payload} = slg_protocol_api:encode_payload(Type, PayloadMap),
    %% 原样回传 correlation_id/command_id，客户端才能把异步响应关联到原命令。
    Envelope = #{message_type => slg_protocol_api:message_type(Type),
        correlation_id => maps:get(correlation_id, RequestEnvelope, <<>>),
        command_id => maps:get(command_id, RequestEnvelope, <<>>),
        actor_id => ActorId,
        payload => Payload,
        sent_at_ms => erlang:system_time(millisecond)},
    {ok, Binary} = slg_protocol_api:encode_envelope(Envelope),
    Binary.

-spec cancel_timer(undefined | reference()) -> ok.
cancel_timer(undefined) -> ok;
cancel_timer(Timer) ->
    _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
    ok.
