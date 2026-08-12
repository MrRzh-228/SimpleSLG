-module(slg_player_api).

%% @doc 玩家领域公开 facade；调用方只携带稳定 ID，不依赖动态 supervisor、global 名称或 gen_server 消息。

-export([health/0, registration_world/0, resume_registration/1, registration_status/1,
    summary_by_account/1, attach_account/2, detach/2, snapshot/1, upgrade_building/2,
    building_completed/2]).

-spec health() -> map().
health() -> (slg_core_api:health())#{application => slg_player}.

%% @doc 暴露注册所需的稳定世界配置，避免账号应用依赖玩家领域内部配置模块。
-spec registration_world() -> map().
registration_world() -> slg_player_config:world().

-spec resume_registration(binary()) -> {ok, map()} | {error, map()}.
resume_registration(RegistrationId) -> slg_player_registration:resume(RegistrationId).

-spec registration_status(binary()) -> {ok, map()} | {error, map()}.
registration_status(RegistrationId) -> slg_player_registration:status(RegistrationId).

-spec summary_by_account(pos_integer()) -> {ok, not_found | map()} | {error, map()}.
summary_by_account(AccountId) ->
    case slg_player_repository:find_player_id_by_account(AccountId) of
        {ok, not_found} -> {ok, not_found};
        {ok, PlayerId} ->
            case snapshot(PlayerId) of
                {ok, Snapshot} -> {ok, maps:with([player_id, world_id, player_name,
                    player_version, city_id, city_name, city_x, city_y, city_version], Snapshot)};
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason}
    end.

%% @doc 认证连接绑定账号对应角色；同角色旧连接由玩家 owner 通知顶号并由 Gateway 关闭。
-spec attach_account(pos_integer(), pid()) -> {ok, map()} | {error, map()}.
attach_account(AccountId, ConnectionPid) when is_pid(ConnectionPid) ->
    case slg_player_repository:find_player_id_by_account(AccountId) of
        {ok, PlayerId} when is_integer(PlayerId) ->
            case ensure_player(PlayerId) of
                {ok, PlayerPid} -> slg_player_session:attach(PlayerPid, ConnectionPid);
                {error, Reason} -> {error, Reason}
            end;
        {ok, not_found} -> {error, slg_player_error:new(conflict, player_not_initialized)};
        {error, Reason} -> {error, Reason}
    end.

-spec detach(pos_integer(), pid()) -> ok.
detach(PlayerId, ConnectionPid) when is_pid(ConnectionPid) ->
    case global:whereis_name(global_name(PlayerId)) of
        PlayerPid when is_pid(PlayerPid) -> slg_player_session:detach(PlayerPid, ConnectionPid);
        undefined -> ok
    end.

-spec snapshot(pos_integer()) -> {ok, map()} | {error, map()}.
snapshot(PlayerId) ->
    case ensure_player(PlayerId) of
        {ok, PlayerPid} -> slg_player_session:snapshot(PlayerPid);
        {error, Reason} -> {error, Reason}
    end.

-spec upgrade_building(pos_integer(), map()) -> {ok, map()} | {error, map()}.
upgrade_building(PlayerId, Command) when is_map(Command) ->
    case valid_upgrade_command(Command) of
        true ->
            case ensure_player(PlayerId) of
                {ok, PlayerPid} -> slg_player_session:upgrade_building(PlayerPid, Command);
                {error, Reason} -> {error, Reason}
            end;
        false -> {error, slg_player_error:new(validation, invalid_building_upgrade_command)}
    end.

%% @doc scheduler 完成写入提交后调用。离线角色没有进程时无需补发，下一次恢复会直接读 MySQL。
-spec building_completed(pos_integer(), map()) -> ok.
building_completed(PlayerId, Completion) when is_map(Completion) ->
    case global:whereis_name(global_name(PlayerId)) of
        PlayerPid when is_pid(PlayerPid) -> slg_player_session:building_completed(PlayerPid, Completion);
        undefined -> ok
    end.

-spec ensure_player(pos_integer()) -> {ok, pid()} | {error, map()}.
ensure_player(PlayerId) ->
    case global:whereis_name(global_name(PlayerId)) of
        PlayerPid when is_pid(PlayerPid) -> {ok, PlayerPid};
        undefined -> start_player(PlayerId)
    end.

-spec start_player(pos_integer()) -> {ok, pid()} | {error, map()}.
start_player(PlayerId) ->
    case slg_player_session_sup:start_player(PlayerId) of
        {ok, PlayerPid} -> {ok, PlayerPid};
        {error, {already_started, PlayerPid}} -> {ok, PlayerPid};
        {error, {shutdown, already_online}} -> resolve_started(PlayerId);
        {error, Reason} ->
            case domain_start_error(Reason) of
                {ok, Error} -> {error, Error};
                error ->
                    case resolve_started(PlayerId) of
                        {ok, PlayerPid} -> {ok, PlayerPid};
                        {error, _} -> {error, (slg_player_error:new(retryable,
                            player_process_unavailable, true))#{reason => safe_reason(Reason)}}
                    end
            end
    end.

-spec resolve_started(pos_integer()) -> {ok, pid()} | {error, map()}.
resolve_started(PlayerId) ->
    case global:whereis_name(global_name(PlayerId)) of
        PlayerPid when is_pid(PlayerPid) -> {ok, PlayerPid};
        undefined -> {error, slg_player_error:new(retryable,
            player_process_unavailable, true)}
    end.

-spec global_name(pos_integer()) -> {slg_player, pos_integer()}.
global_name(PlayerId) -> {slg_player, PlayerId}.

-spec safe_reason(term()) -> atom().
safe_reason(_Reason) -> start_failed.

-spec domain_start_error(term()) -> {ok, map()} | error.
domain_start_error(Error = #{class := _, code := _, retryable := _}) -> {ok, Error};
domain_start_error(Tuple) when is_tuple(Tuple) -> domain_start_error(tuple_to_list(Tuple));
domain_start_error([Head | Rest]) ->
    case domain_start_error(Head) of
        {ok, _} = Found -> Found;
        error -> domain_start_error(Rest)
    end;
domain_start_error([]) -> error;
domain_start_error(_Other) -> error.

-spec valid_upgrade_command(map()) -> boolean().
valid_upgrade_command(#{command_id := CommandId, correlation_id := CorrelationId,
        building_id := BuildingId}) ->
    is_binary(CommandId) andalso byte_size(CommandId) >= 8 andalso byte_size(CommandId) =< 64 andalso
        is_binary(CorrelationId) andalso is_integer(BuildingId) andalso BuildingId > 0;
valid_upgrade_command(_Command) -> false.
