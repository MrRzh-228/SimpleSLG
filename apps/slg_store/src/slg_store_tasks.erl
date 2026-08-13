-module(slg_store_tasks).

%% @doc MySQL 中持久 deadline task 的 adapter。
%%
%% task 状态、attempts 和 claim lease 都在同一事务内校验和变更；Redis 只由
%% slg_store_api 维护到期索引，丢失或清空后可以从这里重建。claim_owner 是
%% 可序列化的 scheduler incarnation，而不是 PID，过期 claim 允许另一节点接管。

-export([validate/1, enqueue/2, claim/3, complete/3, retry/3,
    recover_expired/1, due_from_mysql/1, active_for_index/2, state/1,
    backoff_seconds/2, retry_policy/2]).

-ifdef(TEST).
-export([expired_recovery_attempts/3]).
-endif.

-type task() :: map().

-spec validate(term()) -> ok | {error, [atom()]}.
validate(Task) when is_map(Task) ->
    Checks = [
        {task_id, fun valid_id/1},
        {task_type, fun valid_name/1},
        {aggregate_type, fun valid_name/1},
        {aggregate_id, fun(Value) -> is_integer(Value) andalso Value >= 0 end},
        {command_id, fun valid_optional_id/1},
        {deadline, fun(Value) -> is_integer(Value) andalso Value >= 0 end},
        {payload, fun is_map/1},
        {payload_version, fun(Value) -> is_integer(Value) andalso Value > 0 end},
        {max_attempts, fun valid_max_attempts/1}
    ],
    Errors = [Key || {Key, Validator} <- Checks,
        not Validator(maps:get(Key, Task, undefined))],
    case Errors of
        [] -> ok;
        _ -> {error, Errors}
    end;
validate(_Task) -> {error, [task]}.

-spec enqueue(slg_store_api:tx(), task()) -> {ok, binary()} | {error, term()}.
enqueue(Tx, Task) ->
    case validate(Task) of
        ok ->
            TaskId = maps:get(task_id, Task),
            Payload = iolist_to_binary(json:encode(maps:get(payload, Task))),
            Insert = <<"INSERT INTO tasks (task_id, task_type, aggregate_type, aggregate_id, "
                "command_id, status, deadline, payload, payload_version, max_attempts) "
                "VALUES (?, ?, ?, ?, ?, 'pending', FROM_UNIXTIME(?), ?, ?, ?) "
                "ON DUPLICATE KEY UPDATE task_id = VALUES(task_id)">>,
            Params = [TaskId, maps:get(task_type, Task), maps:get(aggregate_type, Task),
                maps:get(aggregate_id, Task), normalize_command(maps:get(command_id, Task, null)),
                maps:get(deadline, Task), Payload, maps:get(payload_version, Task),
                maps:get(max_attempts, Task, 10)],
            case slg_store_api:query(Tx, Insert, Params) of
                ok -> resolve_enqueue(Tx, Task);
                {error, Reason} -> {error, Reason}
            end;
        {error, Errors} -> {error, {invalid_task, Errors}}
    end.

-spec claim(binary(), binary(), pos_integer()) -> {ok, task()} | {error, map()}.
claim(TaskId, OwnerId, LeaseSeconds) ->
    case valid_id(TaskId) andalso valid_owner(OwnerId) andalso valid_lease(LeaseSeconds) of
        true ->
            case slg_store_api:transaction(fun(Tx) ->
                claim_tx(Tx, TaskId, OwnerId, LeaseSeconds)
            end) of
                {ok, Result} -> {ok, Result};
                {error, Error} when is_map(Error) -> {error, Error};
                {error, _Reason} -> {error, task_error(internal, task_claim_failed, true)}
            end;
        false -> {error, task_error(validation, invalid_claim, false)}
    end.

-spec complete(binary(), binary(), map()) -> {ok, completed | already_completed} | {error, map()}.
complete(TaskId, OwnerId, Result) when is_map(Result) ->
    case valid_id(TaskId) andalso valid_owner(OwnerId) of
        true ->
            Payload = iolist_to_binary(json:encode(Result)),
            case slg_store_api:transaction(fun(Tx) ->
                complete_tx(Tx, TaskId, OwnerId, Payload)
            end) of
                {ok, Reply} -> {ok, Reply};
                {error, Error} when is_map(Error) -> {error, Error};
                {error, _Reason} -> {error, task_error(internal, task_complete_failed, true)}
            end;
        false -> {error, task_error(validation, invalid_completion, false)}
    end;
complete(_TaskId, _OwnerId, _Result) ->
    {error, task_error(validation, invalid_completion, false)}.

-spec retry(binary(), binary(), term()) -> {ok, pending | failed} | {error, map()}.
retry(TaskId, OwnerId, Reason) ->
    case valid_id(TaskId) andalso valid_owner(OwnerId) of
        true ->
            ErrorText = error_text(Reason),
            case slg_store_api:transaction(fun(Tx) ->
                retry_tx(Tx, TaskId, OwnerId, Reason, ErrorText)
            end) of
                {ok, Reply} -> {ok, Reply};
                {error, Error} when is_map(Error) -> {error, Error};
                {error, _Reason} -> {error, task_error(internal, task_retry_failed, true)}
            end;
        false -> {error, task_error(validation, invalid_retry, false)}
    end.

-spec recover_expired(pos_integer()) -> {ok, [binary()]} | {error, map()}.
recover_expired(Limit) when is_integer(Limit), Limit > 0, Limit =< 1000 ->
    case slg_store_api:transaction(fun(Tx) -> recover_expired_tx(Tx, Limit) end) of
        {ok, Ids} -> {ok, Ids};
        {error, Error} when is_map(Error) -> {error, Error};
        {error, _Reason} -> {error, task_error(internal, task_recovery_failed, true)}
    end;
recover_expired(_Limit) -> {error, task_error(validation, invalid_recovery_limit, false)}.

-spec due_from_mysql(pos_integer()) -> {ok, [binary()]} | {error, map()}.
due_from_mysql(Limit) when is_integer(Limit), Limit > 0, Limit =< 1000 ->
    Sql = <<"SELECT task_id FROM tasks WHERE "
        "(status = 'pending' AND deadline <= UTC_TIMESTAMP(6)) OR "
        "(status = 'running' AND claim_until IS NOT NULL AND claim_until <= UTC_TIMESTAMP(6)) "
        "ORDER BY deadline, task_id LIMIT ?">>,
    case slg_store_api:query(Sql, [Limit]) of
        {ok, _Columns, Rows} -> {ok, [to_binary(TaskId) || [TaskId] <- Rows]};
        {error, _Reason} -> {error, task_error(internal, task_scan_failed, true)};
        _ -> {error, task_error(internal, task_scan_failed, true)}
    end;
due_from_mysql(_Limit) -> {error, task_error(validation, invalid_scan_limit, false)}.

-spec active_for_index(binary() | undefined, pos_integer()) ->
    {ok, [{binary(), non_neg_integer()}]} | {error, map()}.
active_for_index(AfterId, Limit) ->
    ValidCursor = AfterId =:= undefined orelse valid_id(AfterId),
    case ValidCursor andalso is_integer(Limit) andalso Limit > 0 andalso Limit =< 1000 of
        true ->
            {Sql, Params} = case AfterId of
                undefined ->
                    {<<"SELECT task_id, CAST(UNIX_TIMESTAMP(deadline) AS UNSIGNED) "
                        "FROM tasks WHERE status IN ('pending', 'running') "
                        "ORDER BY task_id LIMIT ?">>, [Limit]};
                _ ->
                    {<<"SELECT task_id, CAST(UNIX_TIMESTAMP(deadline) AS UNSIGNED) "
                        "FROM tasks WHERE status IN ('pending', 'running') AND task_id > ? "
                        "ORDER BY task_id LIMIT ?">>, [AfterId, Limit]}
            end,
            case slg_store_api:query(Sql, Params) of
                {ok, _Columns, Rows} ->
                    {ok, [{to_binary(TaskId), to_integer(Deadline)} || [TaskId, Deadline] <- Rows]};
                {error, _Reason} -> {error, task_error(internal, task_index_scan_failed, true)};
                _ -> {error, task_error(internal, task_index_scan_failed, true)}
            end;
        false -> {error, task_error(validation, invalid_index_scan, false)}
    end.

-spec state(binary()) -> {ok, task()} | {error, map()}.
state(TaskId) when is_binary(TaskId) ->
    Sql = <<"SELECT task_id, task_type, aggregate_type, aggregate_id, command_id, status, "
        "CAST(UNIX_TIMESTAMP(deadline) AS UNSIGNED), CAST(payload AS CHAR), payload_version, "
        "attempts, max_attempts, claim_owner, "
        "CASE WHEN claim_until IS NULL THEN NULL ELSE CAST(UNIX_TIMESTAMP(claim_until) AS UNSIGNED) END, "
        "last_error, completed_at IS NOT NULL FROM tasks WHERE task_id = ?">>,
    case slg_store_api:query(Sql, [TaskId]) of
        {ok, _Columns, [Row]} -> {ok, task_from_row(Row)};
        {ok, _Columns, []} -> {error, task_error(conflict, task_not_found, false)};
        {error, _Reason} -> {error, task_error(internal, task_state_failed, true)};
        _ -> {error, task_error(internal, task_state_failed, true)}
    end;
state(_TaskId) -> {error, task_error(validation, invalid_task_id, false)}.

-spec backoff_seconds(pos_integer(), pos_integer()) -> pos_integer().
backoff_seconds(Attempts, Maximum) when is_integer(Attempts), Attempts > 0,
        is_integer(Maximum), Maximum > 0 ->
    min(1 bsl min(Attempts - 1, 30), Maximum).

-spec resolve_enqueue(slg_store_api:tx(), task()) -> {ok, binary()} | {error, map()}.
resolve_enqueue(Tx, Task) ->
    TaskId = maps:get(task_id, Task),
    CommandId = maps:get(command_id, Task, null),
    case slg_store_api:query(Tx,
            <<"SELECT command_id FROM tasks WHERE task_id = ? FOR UPDATE">>, [TaskId]) of
        {ok, _Columns, [[StoredCommandId]]} ->
            case same_command(StoredCommandId, CommandId) of
                true -> {ok, TaskId};
                false -> {error, task_error(conflict, task_id_reused, false)}
            end;
        {ok, _Columns, []} ->
            resolve_command_collision(Tx, CommandId);
        {error, Reason} -> {error, Reason};
        _ -> {error, task_error(internal, task_resolution_failed, true)}
    end.

-spec resolve_command_collision(slg_store_api:tx(), term()) -> {ok, binary()} | {error, map()}.
resolve_command_collision(_Tx, CommandId) when CommandId =:= null; CommandId =:= undefined ->
    {error, task_error(internal, task_insert_not_visible, true)};
resolve_command_collision(Tx, CommandId) ->
    case slg_store_api:query(Tx,
            <<"SELECT task_id FROM tasks WHERE command_id = ? FOR UPDATE">>, [CommandId]) of
        {ok, _Columns, [[ExistingTaskId]]} ->
            {error, task_error(conflict, {command_id_reused, to_binary(ExistingTaskId)}, false)};
        {ok, _Columns, []} -> {error, task_error(internal, task_insert_not_visible, true)};
        {error, Reason} -> {error, Reason};
        _ -> {error, task_error(internal, task_resolution_failed, true)}
    end.

-spec claim_tx(slg_store_api:tx(), binary(), binary(), pos_integer()) ->
    {ok, task()} | {error, map()}.
claim_tx(Tx, TaskId, OwnerId, LeaseSeconds) ->
    case load_claimable(Tx, TaskId) of
        {ok, Task = #{status := Status, due := Due, claim_expired := ClaimExpired,
                attempts := Attempts, max_attempts := MaxAttempts}} ->
            case claim_decision(Status, Due, ClaimExpired, Attempts, MaxAttempts) of
                claim ->
                    Sql = <<"UPDATE tasks SET status = 'running', claim_owner = ?, "
                        "claim_until = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), "
                        "attempts = attempts + 1, updated_at = UTC_TIMESTAMP(6) "
                        "WHERE task_id = ?">>,
                    case slg_store_api:query(Tx, Sql, [OwnerId, LeaseSeconds, TaskId]) of
                        ok -> {ok, Task#{status => running, claim_owner => OwnerId,
                            attempts => Attempts + 1, claim_expired => false}};
                        {error, Reason} -> {error, Reason}
                    end;
                max_attempts ->
                    ok = mark_failed(Tx, TaskId, <<"max_attempts_exhausted">>),
                    {error, task_error(conflict, max_attempts_exhausted, false)};
                {error, Code, Retryable} -> {error, task_error(conflict, Code, Retryable)}
            end;
        {error, Error} -> {error, Error}
    end.

-spec complete_tx(slg_store_api:tx(), binary(), binary(), binary()) ->
    {ok, completed | already_completed} | {error, map()}.
complete_tx(Tx, TaskId, OwnerId, Payload) ->
    case load_claim(Tx, TaskId) of
        {ok, #{status := succeeded}} -> {ok, already_completed};
        {ok, #{status := running, claim_owner := OwnerId, claim_valid := true}} ->
            %% SELECT FOR UPDATE 只能保证读取时的所有权；VM 暂停后租约可能刚好到期。
            %% 因此最终写入再次在 SQL 条件中 fencing，旧 owner 绝不能提交迟到完成。
            Sql = <<"UPDATE tasks SET status = 'succeeded', result_payload = ?, "
                "claim_owner = NULL, claim_until = NULL, completed_at = UTC_TIMESTAMP(6), "
                "updated_at = UTC_TIMESTAMP(6), last_error = NULL WHERE task_id = ? "
                "AND status = 'running' AND claim_owner = ? "
                "AND claim_until > UTC_TIMESTAMP(6)">>,
            case fenced_update(Tx, Sql, [Payload, TaskId, OwnerId]) of
                ok -> {ok, completed};
                stale -> {error, task_error(not_owner, task_claim_expired, true)};
                {error, Reason} -> {error, Reason}
            end;
        {ok, #{status := running, claim_owner := _StoredOwner, claim_valid := false}} ->
            {error, task_error(not_owner, task_claim_expired, true)};
        {ok, #{status := running}} -> {error, task_error(not_owner, task_not_claimed, true)};
        {ok, #{status := failed}} -> {error, task_error(conflict, task_failed, false)};
        {ok, _Other} -> {error, task_error(conflict, task_not_running, false)};
        {error, Error} -> {error, Error}
    end.

-spec retry_tx(slg_store_api:tx(), binary(), binary(), term(), binary()) ->
    {ok, pending | failed} | {error, map()}.
retry_tx(Tx, TaskId, OwnerId, Reason, ErrorText) ->
    case load_claim(Tx, TaskId) of
        {ok, #{status := running, claim_owner := OwnerId, claim_valid := true,
                task_type := TaskType, attempts := Attempts, max_attempts := MaxAttempts}} ->
            case {Attempts >= MaxAttempts, retry_policy(TaskType, Reason)} of
                {true, recoverable} ->
                    %% 行军交接是 MySQL 权威恢复任务；普通 owner/claim/基础设施瞬态故障
                    %% 到达轮转上限时重开计数周期，仍使用原 task_id 与当前 claim final fence。
                    requeue_claimed(Tx, TaskId, OwnerId, ErrorText, Attempts, true);
                {true, permanent} ->
                    case mark_failed_claimed(Tx, TaskId, OwnerId, ErrorText) of
                        ok -> {ok, failed};
                        stale -> {error, task_error(not_owner, task_claim_expired, true)};
                        {error, FailureReason} -> {error, FailureReason}
                    end;
                {false, _Policy} ->
                    requeue_claimed(Tx, TaskId, OwnerId, ErrorText, Attempts, false)
            end;
        {ok, #{status := running, claim_valid := false}} ->
            {error, task_error(not_owner, task_claim_expired, true)};
        {ok, #{status := running}} -> {error, task_error(not_owner, task_not_claimed, true)};
        {ok, #{status := succeeded}} -> {error, task_error(conflict, task_already_completed, false)};
        {ok, #{status := failed}} -> {ok, failed};
        {ok, _Other} -> {error, task_error(conflict, task_not_running, false)};
        {error, Error} -> {error, Error}
    end.

%% @doc 只有行军两段交接的明确瞬态错误可以跨 max_attempts 周期恢复；格式/领域冲突
%% 仍按有限次数进入 failed，避免坏 payload 无限热循环。
-spec retry_policy(binary(), term()) -> recoverable | permanent.
retry_policy(TaskType, Reason) when TaskType =:= <<"world.march.arrive.v1">>;
        TaskType =:= <<"world.march.source_confirm.v1">> ->
    case recoverable_reason(Reason) of true -> recoverable; false -> permanent end;
retry_policy(_TaskType, _Reason) -> permanent.

-spec recoverable_reason(term()) -> boolean().
recoverable_reason(#{retryable := true}) -> true;
recoverable_reason(cycle_deadline) -> true;
recoverable_reason({task_not_accepted, Reason}) -> recoverable_reason(Reason);
recoverable_reason(Reason) -> lists:member(Reason,
    [not_owner, backpressure, worker_unavailable, no_subscribers, not_accepted,
        timeout, unavailable, handler_capacity_exceeded]).

-spec requeue_claimed(slg_store_api:tx(), binary(), binary(), binary(), non_neg_integer(),
    boolean()) -> {ok, pending} | {error, map()}.
requeue_claimed(Tx, TaskId, OwnerId, ErrorText, Attempts, ResetAttempts) ->
    Delay = backoff_seconds(Attempts, 300),
    AttemptsSql = case ResetAttempts of true -> <<", attempts = 0">>; false -> <<>> end,
    Sql = <<"UPDATE tasks SET status = 'pending', deadline = "
        "TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), claim_owner = NULL, "
        "claim_until = NULL, last_error = ?, updated_at = UTC_TIMESTAMP(6)",
        AttemptsSql/binary, " WHERE task_id = ? AND status = 'running' AND claim_owner = ? "
        "AND claim_until > UTC_TIMESTAMP(6)">>,
    case fenced_update(Tx, Sql, [Delay, ErrorText, TaskId, OwnerId]) of
        ok -> {ok, pending};
        stale -> {error, task_error(not_owner, task_claim_expired, true)};
        {error, Reason} -> {error, Reason}
    end.

-spec recover_expired_tx(slg_store_api:tx(), pos_integer()) -> {ok, [binary()]} | {error, term()}.
recover_expired_tx(Tx, Limit) ->
    Select = <<"SELECT task_id, task_type, attempts, max_attempts FROM tasks "
        "WHERE status = 'running' "
        "AND claim_until IS NOT NULL AND claim_until <= UTC_TIMESTAMP(6) "
        "ORDER BY claim_until, task_id LIMIT ? FOR UPDATE SKIP LOCKED">>,
    case slg_store_api:query(Tx, Select, [Limit]) of
        {ok, _Columns, Rows} ->
            Expired = [{to_binary(TaskId), to_binary(TaskType), to_integer(Attempts),
                to_integer(MaxAttempts)}
                || [TaskId, TaskType, Attempts, MaxAttempts] <- Rows],
            Ids = [TaskId || {TaskId, _TaskType, _Attempts, _MaxAttempts} <- Expired],
            case reset_expired(Tx, Expired) of
                ok -> {ok, Ids};
                {error, Reason} -> {error, Reason}
            end;
        {error, Reason} -> {error, Reason};
        _ -> {error, task_error(internal, task_recovery_scan_failed, true)}
    end.

-spec reset_expired(slg_store_api:tx(),
    [{binary(), binary(), non_neg_integer(), pos_integer()}]) -> ok | {error, term()}.
reset_expired(_Tx, []) -> ok;
reset_expired(Tx, [{TaskId, TaskType, Attempts, MaxAttempts} | Rest]) ->
    RecoveryAttempts = expired_recovery_attempts(TaskType, Attempts, MaxAttempts),
    %% SELECT FOR UPDATE 与本条实时过期条件共同 fencing；只有两类 MySQL 权威行军任务
    %% 在 worker 连续中断耗尽 attempts 后重开周期，其他 task 保留原耗尽语义。
    Sql = <<"UPDATE tasks SET status = 'pending', deadline = UTC_TIMESTAMP(6), attempts = ?, "
        "claim_owner = NULL, claim_until = NULL, updated_at = UTC_TIMESTAMP(6) "
        "WHERE task_id = ? AND status = 'running' AND claim_until IS NOT NULL "
        "AND claim_until <= UTC_TIMESTAMP(6)">>,
    case fenced_update(Tx, Sql, [RecoveryAttempts, TaskId]) of
        ok -> reset_expired(Tx, Rest);
        stale -> {error, task_error(not_owner, task_claim_recovery_stale, true)};
        {error, Reason} -> {error, Reason}
    end.

-spec expired_recovery_attempts(binary(), non_neg_integer(), pos_integer()) ->
    non_neg_integer().
expired_recovery_attempts(TaskType, Attempts, MaxAttempts)
        when (TaskType =:= <<"world.march.arrive.v1">> orelse
            TaskType =:= <<"world.march.source_confirm.v1">>) andalso
            Attempts >= MaxAttempts ->
    0;
expired_recovery_attempts(_TaskType, Attempts, _MaxAttempts) -> Attempts.

-spec load_claimable(slg_store_api:tx(), binary()) -> {ok, task()} | {error, map()}.
load_claimable(Tx, TaskId) ->
    Sql = <<"SELECT task_id, task_type, aggregate_type, aggregate_id, command_id, status, "
        "CAST(UNIX_TIMESTAMP(deadline) AS UNSIGNED), CAST(payload AS CHAR), payload_version, "
        "attempts, max_attempts, claim_owner, "
        "CASE WHEN claim_until IS NULL THEN NULL ELSE CAST(UNIX_TIMESTAMP(claim_until) AS UNSIGNED) END, "
        "deadline <= UTC_TIMESTAMP(6), "
        "(claim_until IS NULL OR claim_until <= UTC_TIMESTAMP(6)) "
        "FROM tasks WHERE task_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [TaskId]) of
        {ok, _Columns, [Row]} -> {ok, task_from_claim_row(Row)};
        {ok, _Columns, []} -> {error, task_error(conflict, task_not_found, false)};
        {error, Reason} -> {error, Reason};
        _ -> {error, task_error(internal, task_lookup_failed, true)}
    end.

-spec load_claim(slg_store_api:tx(), binary()) -> {ok, map()} | {error, map()}.
load_claim(Tx, TaskId) ->
    Sql = <<"SELECT task_type, status, claim_owner, claim_until > UTC_TIMESTAMP(6), attempts, "
        "max_attempts FROM tasks WHERE task_id = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [TaskId]) of
        {ok, _Columns, [[TaskType, Status, Owner, ClaimValid, Attempts, MaxAttempts]]} ->
            {ok, #{task_type => to_binary(TaskType), status => status_atom(Status),
                claim_owner => nullable_binary(Owner),
                claim_valid => ClaimValid =:= 1, attempts => to_integer(Attempts),
                max_attempts => to_integer(MaxAttempts)}};
        {ok, _Columns, []} -> {error, task_error(conflict, task_not_found, false)};
        {error, Reason} -> {error, Reason};
        _ -> {error, task_error(internal, task_lookup_failed, true)}
    end.

-spec mark_failed(slg_store_api:tx(), binary(), binary()) -> ok | {error, term()}.
mark_failed(Tx, TaskId, ErrorText) ->
    slg_store_api:query(Tx, <<"UPDATE tasks SET status = 'failed', "
        "claim_owner = NULL, claim_until = NULL, completed_at = UTC_TIMESTAMP(6), "
        "last_error = ?, updated_at = UTC_TIMESTAMP(6) WHERE task_id = ?">>,
        [ErrorText, TaskId]).

%% @doc 对已领取 task 的终态更新必须把 owner 与实时 lease 放在同一条 UPDATE。
-spec mark_failed_claimed(slg_store_api:tx(), binary(), binary(), binary()) ->
    ok | stale | {error, term()}.
mark_failed_claimed(Tx, TaskId, OwnerId, ErrorText) ->
    Sql = <<"UPDATE tasks SET status = 'failed', claim_owner = NULL, claim_until = NULL, "
        "completed_at = UTC_TIMESTAMP(6), last_error = ?, updated_at = UTC_TIMESTAMP(6) "
        "WHERE task_id = ? AND status = 'running' AND claim_owner = ? "
        "AND claim_until > UTC_TIMESTAMP(6)">>,
    fenced_update(Tx, Sql, [ErrorText, TaskId, OwnerId]).

%% mysql 驱动的 UPDATE 只返回 ok；ROW_COUNT 让调用方可将租约过期精确归类为 not_owner。
-spec fenced_update(slg_store_api:tx(), iodata(), [term()]) -> ok | stale | {error, term()}.
fenced_update(Tx, Sql, Params) ->
    case slg_store_api:query(Tx, Sql, Params) of
        ok ->
            case slg_store_api:query(Tx, <<"SELECT ROW_COUNT()">>, []) of
                {ok, _Columns, [[Count]]} when Count =:= 1; Count =:= <<"1">> -> ok;
                {ok, _Columns, [[Count]]} when Count =:= 0; Count =:= <<"0">> -> stale;
                {ok, _Columns, [[Count]]} -> {error, {unexpected_row_count, Count}};
                {error, Reason} -> {error, Reason};
                _ -> {error, task_update_count_failed}
            end;
        {error, Reason} -> {error, Reason}
    end.

-spec claim_decision(pending | running | succeeded | failed, boolean(), boolean(),
    non_neg_integer(), pos_integer()) ->
    claim | max_attempts | {error, atom(), boolean()}.
claim_decision(pending, true, _ClaimExpired, Attempts, MaxAttempts) when Attempts < MaxAttempts -> claim;
claim_decision(running, _Due, true, Attempts, MaxAttempts) when Attempts < MaxAttempts -> claim;
claim_decision(pending, true, _ClaimExpired, _Attempts, _MaxAttempts) -> max_attempts;
claim_decision(running, _Due, true, _Attempts, _MaxAttempts) -> max_attempts;
claim_decision(pending, false, _ClaimExpired, _Attempts, _MaxAttempts) ->
    {error, task_not_due, true};
claim_decision(running, _Due, false, _Attempts, _MaxAttempts) ->
    {error, task_claimed, true};
claim_decision(succeeded, _Due, _ClaimExpired, _Attempts, _MaxAttempts) ->
    {error, task_already_completed, false};
claim_decision(failed, _Due, _ClaimExpired, _Attempts, _MaxAttempts) ->
    {error, task_failed, false}.

-spec task_from_claim_row(list()) -> task().
task_from_claim_row([TaskId, TaskType, AggregateType, AggregateId, CommandId, Status,
        Deadline, Payload, PayloadVersion, Attempts, MaxAttempts, ClaimOwner, ClaimUntil,
        Due, ClaimExpired]) ->
    #{task_id => to_binary(TaskId), task_type => to_binary(TaskType),
        aggregate_type => to_binary(AggregateType), aggregate_id => to_integer(AggregateId),
        command_id => nullable_binary(CommandId), status => status_atom(Status),
        deadline => to_integer(Deadline), payload => decode_payload(Payload),
        payload_version => to_integer(PayloadVersion), attempts => to_integer(Attempts),
        max_attempts => to_integer(MaxAttempts), claim_owner => nullable_binary(ClaimOwner),
        claim_until => nullable_integer(ClaimUntil), due => Due =:= 1,
        claim_expired => ClaimExpired =:= 1}.

-spec task_from_row(list()) -> task().
task_from_row([TaskId, TaskType, AggregateType, AggregateId, CommandId, Status,
        Deadline, Payload, PayloadVersion, Attempts, MaxAttempts, ClaimOwner, ClaimUntil,
        LastError, Completed]) ->
    #{task_id => to_binary(TaskId), task_type => to_binary(TaskType),
        aggregate_type => to_binary(AggregateType), aggregate_id => to_integer(AggregateId),
        command_id => nullable_binary(CommandId), status => status_atom(Status),
        deadline => to_integer(Deadline), payload => decode_payload(Payload),
        payload_version => to_integer(PayloadVersion), attempts => to_integer(Attempts),
        max_attempts => to_integer(MaxAttempts), claim_owner => nullable_binary(ClaimOwner),
        claim_until => nullable_integer(ClaimUntil), last_error => nullable_binary(LastError),
        completed => Completed =:= 1}.

-spec status_atom(term()) -> pending | running | succeeded | failed.
status_atom(pending) -> pending;
status_atom(running) -> running;
status_atom(succeeded) -> succeeded;
status_atom(failed) -> failed;
status_atom(<<"pending">>) -> pending;
status_atom(<<"running">>) -> running;
status_atom(<<"succeeded">>) -> succeeded;
status_atom(<<"failed">>) -> failed;
status_atom(Value) when is_list(Value) -> status_atom(unicode:characters_to_binary(Value));
status_atom(_) -> pending.

-spec decode_payload(term()) -> map().
decode_payload(Value) when is_binary(Value) ->
    try json:decode(Value) of
        Map when is_map(Map) -> Map;
        _ -> #{}
    catch
        _:_ -> #{}
    end;
decode_payload(Value) when is_list(Value) -> decode_payload(unicode:characters_to_binary(Value));
decode_payload(_) -> #{}.

-spec valid_id(term()) -> boolean().
valid_id(Value) -> is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 64.

-spec valid_name(term()) -> boolean().
valid_name(Value) -> is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 128.

-spec valid_optional_id(term()) -> boolean().
valid_optional_id(undefined) -> true;
valid_optional_id(null) -> true;
valid_optional_id(Value) -> valid_id(Value).

-spec valid_max_attempts(term()) -> boolean().
valid_max_attempts(undefined) -> true;
valid_max_attempts(Value) -> is_integer(Value) andalso Value >= 1 andalso Value =< 10.

-spec valid_owner(term()) -> boolean().
valid_owner(Value) -> is_binary(Value) andalso byte_size(Value) > 0 andalso byte_size(Value) =< 255.

-spec valid_lease(term()) -> boolean().
valid_lease(Value) -> is_integer(Value) andalso Value >= 1 andalso Value =< 3600.

-spec same_command(term(), term()) -> boolean().
same_command(Left, Right) when (Left =:= null orelse Left =:= undefined),
        (Right =:= null orelse Right =:= undefined) -> true;
same_command(Left, Right) -> nullable_binary(Left) =:= nullable_binary(Right).

-spec nullable_binary(term()) -> null | binary().
nullable_binary(null) -> null;
nullable_binary(undefined) -> null;
nullable_binary(Value) -> to_binary(Value).

-spec normalize_command(term()) -> null | binary().
normalize_command(undefined) -> null;
normalize_command(null) -> null;
normalize_command(Value) -> to_binary(Value).

-spec nullable_integer(term()) -> undefined | integer().
nullable_integer(null) -> undefined;
nullable_integer(undefined) -> undefined;
nullable_integer(Value) -> to_integer(Value).

-spec to_integer(term()) -> integer().
to_integer(Value) when is_integer(Value) -> Value;
to_integer(Value) when is_float(Value) -> trunc(Value);
to_integer(Value) when is_binary(Value) -> binary_to_integer(Value);
to_integer(Value) when is_list(Value) -> list_to_integer(Value).

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value);
to_binary(Value) -> iolist_to_binary(io_lib:format("~p", [Value])).

-spec error_text(term()) -> binary().
error_text(Value) when is_binary(Value) -> binary:part(Value, 0, min(byte_size(Value), 512));
error_text(Value) -> error_text(iolist_to_binary(io_lib:format("~p", [Value]))).

-spec task_error(atom(), term(), boolean()) -> map().
task_error(Class, Code, Retryable) -> #{class => Class, code => Code, retryable => Retryable}.
