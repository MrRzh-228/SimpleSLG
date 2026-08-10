-module(slg_player_registration).

%% @doc 注册 Saga 编排器。每次调用只依据 MySQL 当前状态推进，节点在任一步宕机后可用同一 registration_id 继续。

-export([resume/1, status/1]).

-spec resume(binary()) -> {ok, map()} | {error, map()}.
resume(RegistrationId) when is_binary(RegistrationId), byte_size(RegistrationId) > 0,
        byte_size(RegistrationId) =< 64 ->
    resume_step(RegistrationId, 3);
resume(_RegistrationId) ->
    {error, slg_player_error:new(validation, invalid_registration_id)}.

-spec status(binary()) -> {ok, map()} | {error, map()}.
status(RegistrationId) when is_binary(RegistrationId), byte_size(RegistrationId) > 0,
        byte_size(RegistrationId) =< 64 ->
    case slg_player_repository:registration(RegistrationId) of
        {ok, not_found} -> {error, slg_player_error:new(validation, registration_not_found)};
        {ok, Saga = #{status := completed, player_id := PlayerId}} ->
            case slg_player_repository:load_snapshot(PlayerId) of
                {ok, Snapshot} -> {ok, Saga#{player => summary(Snapshot)}};
                {error, Reason} -> {error, Reason}
            end;
        {ok, Saga} -> {ok, Saga};
        {error, Reason} -> {error, Reason}
    end;
status(_RegistrationId) ->
    {error, slg_player_error:new(validation, invalid_registration_id)}.

-spec resume_step(binary(), non_neg_integer()) -> {ok, map()} | {error, map()}.
resume_step(RegistrationId, AttemptsLeft) ->
    case slg_player_repository:registration(RegistrationId) of
        {ok, #{status := account_created}} when AttemptsLeft > 0 ->
            case slg_player_repository:reserve_birth(RegistrationId) of
                {ok, _} -> resume_step(RegistrationId, AttemptsLeft - 1);
                {error, Reason} -> handle_step_error(RegistrationId, Reason)
            end;
        {ok, #{status := birth_reserved}} when AttemptsLeft > 0 ->
            case slg_player_repository:initialize_registration(RegistrationId) of
                {ok, _PlayerId} -> resume_step(RegistrationId, AttemptsLeft - 1);
                {error, Reason} -> handle_step_error(RegistrationId, Reason)
            end;
        {ok, #{status := completed}} -> status(RegistrationId);
        {ok, #{status := failed}} -> status(RegistrationId);
        {ok, not_found} -> {error, slg_player_error:new(validation, registration_not_found)};
        {ok, _Saga} -> {error, slg_player_error:new(conflict, invalid_registration_state)};
        {error, Reason} -> {error, Reason}
    end.

-spec handle_step_error(binary(), map()) -> {ok, map()} | {error, map()}.
handle_step_error(_RegistrationId, Error = #{retryable := true}) -> {error, Error};
handle_step_error(RegistrationId, Error) ->
    ErrorCode = maps:get(code, Error, registration_failed),
    case slg_player_repository:fail_registration(RegistrationId, ErrorCode) of
        {ok, _TerminalState} -> status(RegistrationId);
        {error, PersistError} -> {error, PersistError}
    end.

-spec summary(map()) -> map().
summary(Snapshot) -> maps:with([player_id, world_id, player_name, player_version,
    city_id, city_name, city_x, city_y, city_version], Snapshot).
