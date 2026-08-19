-module(slg_gateway_ws_handler).
-behaviour(cowboy_websocket).

%% @doc 二进制 Protobuf WebSocket 会话边界。
%% 连接进程只保存认证后的稳定 account_id/player_id，不保存权威玩家状态；断线不会撤销已提交领域命令。

-export([init/2, websocket_init/1, websocket_handle/2, websocket_info/2, terminate/3]).

-define(CLOSE_POLICY, 1008).
-define(CLOSE_UNSUPPORTED, 1003).
-define(CLOSE_INTERNAL, 1011).

init(Req, _Options) ->
    State = #{authenticated => false, account_id => 0, player_id => 0,
        auth_timer => undefined, metrics_counted => false, pending_world_views => #{}},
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
websocket_info({slg_session_replaced, PlayerId}, State = #{player_id := PlayerId}) ->
    case response(session_replaced,
            #{correlation_id => generated_correlation_id(), command_id => <<>>},
            PlayerId, #{player_id => PlayerId}) of
        {ok, Event} ->
            {[{binary, Event}, {close, ?CLOSE_POLICY, <<"session replaced">>}], State};
        {error, _} -> protocol_encoding_close(State)
    end;
websocket_info({world_view_result, RequestId, Result}, State) ->
    Pending = maps:get(pending_world_views, State, #{}),
    case maps:take(RequestId, Pending) of
        {{ResponseType, Envelope}, Rest} ->
            ResultState = State#{pending_world_views => Rest},
            world_response(ResponseType, Result, Envelope, ResultState);
        {Envelope, Rest} when is_map(Envelope) ->
            %% 兼容升级前已进入当前 connection state 的 map.view 请求。
            ResultState = State#{pending_world_views => Rest},
            world_response(get_map_view_response, Result, Envelope, ResultState);
        error -> {[], State}
    end;
websocket_info(_Info, State) -> {[], State}.

terminate(_Reason, _Req, State) ->
    cancel_timer(maps:get(auth_timer, State, undefined)),
    ok = unregister_gateway_session(State),
    case maps:get(metrics_counted, State, false) of
        true -> ok = slg_gateway_session_metrics:disconnected(self());
        false -> ok
    end,
    case maps:get(player_id, State, 0) of
        PlayerId when PlayerId > 0 ->
            %% detach 使用 erpc:cast，不在 Cowboy terminate callback 中等待远端 I/O。
            ok = slg_gateway_player_client:detach(PlayerId, self());
        _ -> ok
    end,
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
        {ok, #{account_id := AccountId}} -> attach_player(AccountId, Envelope, State);
        {error, Error} ->
            auth_failure(maps:get(code, Error, invalid_access_token),
                maps:get(retryable, Error, false), Envelope, State)
    end.

-spec auth_failure(atom(), boolean(), map(), map()) -> {cowboy_websocket:commands(), map()}.
auth_failure(Code, Retryable, Envelope, State) ->
    Payload = #{authenticated => false, account_id => 0,
        player_id => 0, error_code => atom_to_binary(Code), retryable => Retryable},
    case response(ws_auth_response, Envelope, 0, Payload) of
        {ok, Response} ->
            {[{binary, Response}, {close, ?CLOSE_POLICY, <<"authentication failed">>}], State};
        {error, _} -> protocol_encoding_close(State)
    end.

-spec handle_authenticated(binary(), map()) -> {cowboy_websocket:commands(), map()}.
handle_authenticated(Binary, State = #{player_id := PlayerId}) ->
    case slg_protocol_api:decode_envelope(Binary) of
        {ok, Envelope = #{message_type := <<"ping.request.v1">>, payload := Payload}} ->
            case slg_protocol_api:decode_payload(ping_request, Payload) of
                {ok, Ping} ->
                    Pong = #{client_time_ms => maps:get(client_time_ms, Ping, 0),
                        server_time_ms => erlang:system_time(millisecond)},
                    reply(pong_response, Envelope, PlayerId, Pong, State);
                {error, _} -> protocol_error(invalid_ping_payload, Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"player.snapshot.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(get_player_snapshot_request, Payload) of
                {ok, _Request} ->
                    case slg_gateway_player_client:snapshot(PlayerId) of
                        {ok, Snapshot} ->
                            reply(player_snapshot_response, Envelope, PlayerId,
                                Snapshot, State);
                        {error, Error} -> protocol_error(maps:get(code, Error,
                            player_snapshot_failed), maps:get(retryable, Error, false),
                            Envelope, State)
                    end;
                false -> protocol_error(invalid_command_id, Envelope, State);
                {error, _} -> protocol_error(invalid_snapshot_payload, Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"city.building.upgrade.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(upgrade_city_building_request, Payload) of
                {ok, #{building_id := BuildingId}} when is_integer(BuildingId), BuildingId > 0 ->
                    Command = #{command_id => CommandId,
                        correlation_id => maps:get(correlation_id, Envelope, <<>>),
                        building_id => BuildingId},
                    case slg_gateway_player_client:upgrade_building(PlayerId, Command) of
                        {ok, Result = #{building := _, resources := _}} ->
                            %% 领域结果顶层 task_id 仅用于 MySQL command replay；wire response 的
                            %% 兼容契约只包含 building/resources，任务 ID 已嵌入 building 快照。
                            reply(upgrade_city_building_response, Envelope, PlayerId,
                                maps:with([building, resources], Result), State);
                        {ok, _InvalidResult} ->
                            protocol_error(invalid_building_upgrade_result, true, Envelope, State);
                        {error, Error} -> protocol_error(maps:get(code, Error,
                            building_upgrade_failed), maps:get(retryable, Error, false),
                            Envelope, State)
                    end;
                false -> protocol_error(invalid_command_id, Envelope, State);
                {error, _} -> protocol_error(invalid_building_upgrade_payload, Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"map.view.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(get_map_view_request, Payload) of
                {ok, #{world_id := WorldId, center_x := CenterX,
                        center_y := CenterY, radius := Radius}} when WorldId > 0 ->
                    enqueue_world_request(CommandId, get_map_view_response, Envelope,
                        {get_map_view, [WorldId, CenterX, CenterY, Radius]}, State);
                false -> protocol_error(invalid_command_id, Envelope, State);
                {error, _} -> protocol_error(invalid_map_view_payload, Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"world.build.start.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(start_world_build_request, Payload) of
                {ok, #{world_id := WorldId, x := X, y := Y,
                        building_type := BuildingType}} when WorldId > 0 ->
                    Command = #{command_id => CommandId,
                        correlation_id => maps:get(correlation_id, Envelope, <<>>),
                        world_id => WorldId, x => X, y => Y, building_type => BuildingType},
                    enqueue_world_request(CommandId, start_world_build_response, Envelope,
                        {start_world_build, [PlayerId, Command]}, State);
                false -> protocol_error(invalid_command_id, Envelope, State);
                {error, _} -> protocol_error(invalid_world_build_payload, Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"world.march.start.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(start_march_request, Payload) of
                {ok, #{troop_id := TroopId, world_id := WorldId, start_x := SX,
                        start_y := SY, target_x := TX, target_y := TY}}
                        when TroopId > 0, WorldId > 0 ->
                    Command = #{command_id => CommandId,
                        correlation_id => maps:get(correlation_id, Envelope, <<>>),
                        troop_id => TroopId, world_id => WorldId, start_x => SX, start_y => SY,
                        target_x => TX, target_y => TY},
                    enqueue_world_request(CommandId, start_march_response, Envelope,
                        {start_march, [PlayerId, Command]}, State);
                false -> protocol_error(invalid_command_id, Envelope, State);
                {error, _} -> protocol_error(invalid_march_payload, Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"world.build.status.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(
                        get_world_building_status_request, Payload) of
                {ok, #{building_id := BuildingId}} when BuildingId > 0 ->
                    enqueue_world_request(CommandId, get_world_building_status_response,
                        Envelope, {get_world_building_status, [PlayerId, BuildingId]}, State);
                false -> protocol_error(invalid_command_id, Envelope, State);
                {ok, _} -> protocol_error(invalid_world_building_query_payload,
                    Envelope, State);
                {error, _} -> protocol_error(invalid_world_building_query_payload,
                    Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"world.march.status.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(get_march_status_request, Payload) of
                {ok, #{march_id := MarchId}} when MarchId > 0 ->
                    enqueue_world_request(CommandId, get_march_status_response, Envelope,
                        {get_march_status, [PlayerId, MarchId]}, State);
                false -> protocol_error(invalid_command_id, Envelope, State);
                {ok, _} -> protocol_error(invalid_march_query_payload, Envelope, State);
                {error, _} -> protocol_error(invalid_march_query_payload, Envelope, State)
            end;
        {ok, Envelope = #{message_type := <<"world.task.status.request.v1">>,
                command_id := CommandId, payload := Payload}} ->
            case valid_command_id(CommandId) andalso
                    slg_protocol_api:decode_payload(get_task_status_request, Payload) of
                {ok, #{task_id := TaskId}} when byte_size(TaskId) >= 8,
                        byte_size(TaskId) =< 64 ->
                    enqueue_world_request(CommandId, get_task_status_response, Envelope,
                        {get_task_status, [PlayerId, TaskId]}, State);
                false -> protocol_error(invalid_command_id, Envelope, State);
                {ok, _} -> protocol_error(invalid_world_task_query_payload, Envelope, State);
                {error, _} -> protocol_error(invalid_world_task_query_payload, Envelope, State)
            end;
        {ok, Envelope} -> protocol_error(unknown_message_type, Envelope, State);
        {error, _} -> {[{close, ?CLOSE_POLICY, <<"invalid protobuf envelope">>}], State}
    end.

-spec enqueue_world_request(binary(), atom(), map(), term(), map()) ->
    {cowboy_websocket:commands(), map()}.
enqueue_world_request(RequestId, ResponseType, Envelope, Args, State) ->
    Pending = maps:get(pending_world_views, State, #{}),
    case maps:is_key(RequestId, Pending) of
        true -> protocol_error(map_view_in_flight, true, Envelope, State);
        false ->
            %% Cowboy callback 只做有界本地 admission；远端 erpc/failover 在受监督
            %% temporary worker 中执行，command_id 作为跨异步边界的稳定关联 ID。
            case slg_gateway_world_dispatcher:request(self(), RequestId, Args) of
                ok -> {[], State#{pending_world_views => Pending#{RequestId =>
                    {ResponseType, Envelope}}}};
                {error, busy} -> protocol_error(world_service_busy, true, Envelope, State);
                {error, unavailable} ->
                    protocol_error(world_service_unavailable, true, Envelope, State)
            end
    end.

-spec world_response(atom(), term(), map(), map()) -> {cowboy_websocket:commands(), map()}.
world_response(get_map_view_response, {ok, View}, Envelope, State = #{player_id := PlayerId}) ->
    reply(get_map_view_response, Envelope, PlayerId, map_view_payload(View), State);
world_response(start_world_build_response, {ok, Result}, Envelope,
        State = #{player_id := PlayerId}) ->
    reply(start_world_build_response, Envelope, PlayerId, Result, State);
world_response(start_march_response, {ok, March}, Envelope,
        State = #{player_id := PlayerId}) ->
    reply(start_march_response, Envelope, PlayerId, #{march => March}, State);
world_response(get_world_building_status_response, {ok, Building}, Envelope,
        State = #{player_id := PlayerId}) ->
    reply(get_world_building_status_response, Envelope, PlayerId,
        #{building => Building}, State);
world_response(get_march_status_response, {ok, March}, Envelope,
        State = #{player_id := PlayerId}) ->
    reply(get_march_status_response, Envelope, PlayerId, #{march => March}, State);
world_response(get_task_status_response, {ok, Task}, Envelope,
        State = #{player_id := PlayerId}) ->
    reply(get_task_status_response, Envelope, PlayerId, #{task => Task}, State);
world_response(_Type, {error, Error}, Envelope, State) when is_map(Error) ->
    protocol_error(maps:get(code, Error, map_view_failed),
        maps:get(retryable, Error, false), Envelope, State);
world_response(_Type, _Unexpected, Envelope, State) ->
    protocol_error(map_view_failed, true, Envelope, State).

-spec protocol_error(atom(), map(), map()) -> {cowboy_websocket:commands(), map()}.
protocol_error(Code, Envelope, State) ->
    protocol_error(Code, false, Envelope, State).

-spec protocol_error(atom(), boolean(), map(), map()) ->
    {cowboy_websocket:commands(), map()}.
protocol_error(Code, Retryable, Envelope, State = #{player_id := PlayerId}) ->
    Payload = #{error_code => atom_to_binary(Code), retryable => Retryable},
    case response(error_response, Envelope, PlayerId, Payload) of
        {ok, Response} -> {[{binary, Response}], State};
        {error, _} -> protocol_encoding_close(State)
    end.

-spec reply(atom(), map(), non_neg_integer(), map(), map()) ->
    {cowboy_websocket:commands(), map()}.
reply(Type, RequestEnvelope, ActorId, PayloadMap, State) ->
    case response(Type, RequestEnvelope, ActorId, PayloadMap) of
        {ok, Binary} -> {[{binary, Binary}], State};
        {error, _} ->
            %% 领域成功但 wire payload 超限/无效时，连接仍返回可关联的稳定协议错误；
            %% 不能让 Cowboy connection process 因 badmatch 崩溃而丢失失败语义。
            protocol_error(response_encoding_failed, false, RequestEnvelope, State)
    end.

-spec response(atom(), map(), non_neg_integer(), map()) ->
    {ok, binary()} | {error, map()}.
response(Type, RequestEnvelope, ActorId, PayloadMap) ->
    case slg_protocol_api:encode_payload(Type, PayloadMap) of
        {ok, Payload} ->
            %% 原样回传 correlation_id/command_id，客户端才能把异步响应关联到原命令。
            Envelope = #{message_type => slg_protocol_api:message_type(Type),
                correlation_id => maps:get(correlation_id, RequestEnvelope, <<>>),
                command_id => maps:get(command_id, RequestEnvelope, <<>>),
                actor_id => ActorId,
                payload => Payload,
                sent_at_ms => erlang:system_time(millisecond)},
            slg_protocol_api:encode_envelope(Envelope);
        {error, Error} -> {error, Error}
    end.

-spec attach_player(pos_integer(), map(), map()) -> {cowboy_websocket:commands(), map()}.
attach_player(AccountId, Envelope, State) ->
    case slg_gateway_player_client:attach_account(AccountId, self()) of
        {ok, #{player_id := PlayerId}} ->
            cancel_timer(maps:get(auth_timer, State)),
            ok = replace_gateway_session(PlayerId),
            ok = slg_gateway_session_metrics:authenticated(self()),
            Payload = #{authenticated => true, account_id => AccountId,
                player_id => PlayerId, error_code => <<>>, retryable => false},
            AuthenticatedState = State#{authenticated := true,
                account_id := AccountId, player_id := PlayerId, auth_timer := undefined,
                metrics_counted => true},
            case response(ws_auth_response, Envelope, PlayerId, Payload) of
                {ok, Response} -> {[{binary, Response}], AuthenticatedState};
                {error, _} -> protocol_encoding_close(AuthenticatedState)
            end;
        {error, Error} ->
            auth_failure(maps:get(code, Error, player_service_unavailable),
                maps:get(retryable, Error, true), Envelope, State)
    end.

-spec generated_correlation_id() -> binary().
generated_correlation_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).

-spec protocol_encoding_close(map()) -> {cowboy_websocket:commands(), map()}.
protocol_encoding_close(State) ->
    {[{close, ?CLOSE_INTERNAL, <<"protocol encoding failed">>}], State}.

-spec replace_gateway_session(pos_integer()) -> ok.
replace_gateway_session(PlayerId) ->
    Name = session_name(PlayerId),
    case global:whereis_name(Name) of
        OldPid when is_pid(OldPid), OldPid =/= self() ->
            OldPid ! {slg_session_replaced, PlayerId},
            ok;
        _ -> ok
    end,
    %% global 名称只定位当前连接；角色、令牌和玩家快照仍由 MySQL/领域进程权威管理。
    yes = global:re_register_name(Name, self()),
    ok.

-spec unregister_gateway_session(map()) -> ok.
unregister_gateway_session(State) ->
    case maps:get(player_id, State, 0) of
        PlayerId when PlayerId > 0 ->
            Name = session_name(PlayerId),
            case global:whereis_name(Name) of
                Pid when Pid =:= self() -> global:unregister_name(Name);
                _ -> ok
            end;
        _ -> ok
    end.

-spec session_name(pos_integer()) -> {slg_gateway_session, pos_integer()}.
session_name(PlayerId) -> {slg_gateway_session, PlayerId}.

-spec valid_command_id(binary()) -> boolean().
valid_command_id(CommandId) when byte_size(CommandId) >= 8, byte_size(CommandId) =< 64 ->
    re:run(CommandId, <<"^[A-Za-z0-9._:-]+$">>, [{capture, none}]) =:= match;
valid_command_id(_CommandId) -> false.

-spec map_view_payload(map()) -> map().
map_view_payload(View = #{tiles := Tiles}) ->
    PublicTileFields = [x, y, terrain_type, passable, move_cost, version],
    %% 领域返回 map 不等于协议公开字段；建筑同样逐项投影，防止内部字段意外穿透 WS。
    PublicBuildingFields = [building_id, player_id, x, y, building_type, state, finish_at],
    Buildings = maps:get(buildings, View, []),
    (maps:with([world_id, center_x, center_y, min_x, min_y, max_x, max_y], View))#{
        tiles => [maps:with(PublicTileFields, Tile) || Tile <- Tiles],
        buildings => [maps:with(PublicBuildingFields, Building) || Building <- Buildings]}.

-spec cancel_timer(undefined | reference()) -> ok.
cancel_timer(undefined) -> ok;
cancel_timer(Timer) ->
    _ = erlang:cancel_timer(Timer, [{async, true}, {info, false}]),
    ok.
