-module(slg_scheduler_task_job).

%% @doc 运行在临时受监督进程中的有界 task 发现与投递编排。
%% 每轮无条件扫描 MySQL，Redis 只提供额外候选；扫描到的 MySQL task 会补写 ZSet，
%% 所以 Redis 丢键或事务内 enqueue 未建索引都不能让权威 task 饿死。

-export([run/2, merge_candidates/4]).

-ifdef(TEST).
-export([process_candidates_for_test/5]).
-endif.

-define(RETRY_RESERVE_MS, 50).

-spec run(binary(), boolean()) -> {{ok, map()} | {error, term()}, boolean()}.
run(OwnerId, PreferMysql) ->
    try
        WorkBudget = max(1, slg_scheduler_config:task_cycle_timeout_ms() -
            ?RETRY_RESERVE_MS),
        Deadline = erlang:monotonic_time(millisecond) + WorkBudget,
        BatchSize = slg_scheduler_config:batch_size(),
        Recovery = recover_and_index(BatchSize),
        {Candidates, NextPreferMysql} = candidates(BatchSize, PreferMysql),
        Summary0 = #{recovered => length(Recovery), candidates => length(Candidates),
            claimed => 0, dispatched => 0, retried => 0},
        Summary = process_candidates(Candidates, OwnerId, Summary0, Deadline,
            production_adapter()),
        slg_scheduler_metrics:task(cycle_completed),
        {{ok, Summary}, NextPreferMysql}
    catch
        Class:Reason:Stacktrace ->
            logger:error(#{event => scheduler_task_cycle_failed, class => Class,
                reason => Reason, stacktrace => Stacktrace}),
            slg_scheduler_metrics:task(cycle_failed),
            {{error, scheduler_cycle_failed}, PreferMysql}
    end.

-spec recover_and_index(pos_integer()) -> [binary()].
recover_and_index(Limit) ->
    case slg_store_api:recover_tasks(Limit) of
        {ok, Ids} ->
            Now = slg_core_api:utc_seconds(),
            lists:foreach(fun(TaskId) -> ignore(slg_store_api:task_index_add(TaskId, Now)) end, Ids),
            Ids;
        {error, _Reason} -> []
    end.

-spec candidates(pos_integer(), boolean()) -> {[binary()], boolean()}.
candidates(Limit, PreferMysql) ->
    Now = slg_core_api:utc_seconds(),
    RedisIds = case slg_store_api:task_candidates(Now, Limit) of
        {ok, Ids} -> Ids;
        {error, _Reason} -> []
    end,
    MysqlIds = mysql_candidates(Limit),
    %% 补偿索引只是优化失败后的自愈；即使 Redis 写入再次失败，下面的 MySQL 扫描仍正确。
    lists:foreach(fun(TaskId) -> ignore(slg_store_api:task_index_add(TaskId, Now)) end, MysqlIds),
    {merge_candidates(RedisIds, MysqlIds, Limit, PreferMysql), not PreferMysql}.

-spec mysql_candidates(pos_integer()) -> [binary()].
mysql_candidates(Limit) ->
    case slg_store_api:due_task_ids(Limit) of
        {ok, Ids} -> Ids;
        {error, _Reason} -> []
    end.

%% @doc 两个有界来源交替取值；优先侧每轮翻转，Limit=1 时也不会永久偏向 Redis。
-spec merge_candidates([binary()], [binary()], pos_integer(), boolean()) -> [binary()].
merge_candidates(RedisIds, MysqlIds, Limit, PreferMysql) ->
    {First, Second} = case PreferMysql of
        true -> {MysqlIds, RedisIds};
        false -> {RedisIds, MysqlIds}
    end,
    fair_take(First, Second, Limit, #{}).

-spec fair_take([binary()], [binary()], non_neg_integer(), map()) -> [binary()].
fair_take(_First, _Second, 0, _Seen) -> [];
fair_take([], [], _Remaining, _Seen) -> [];
fair_take([], Second, Remaining, Seen) -> take_unique(Second, Remaining, Seen);
fair_take([Id | Rest], Second, Remaining, Seen) ->
    case maps:is_key(Id, Seen) of
        true -> fair_take(Second, Rest, Remaining, Seen);
        false -> [Id | fair_take(Second, Rest, Remaining - 1, Seen#{Id => true})]
    end.

-spec take_unique([binary()], non_neg_integer(), map()) -> [binary()].
take_unique(_Ids, 0, _Seen) -> [];
take_unique([], _Remaining, _Seen) -> [];
take_unique([Id | Rest], Remaining, Seen) ->
    case maps:is_key(Id, Seen) of
        true -> take_unique(Rest, Remaining, Seen);
        false -> [Id | take_unique(Rest, Remaining - 1, Seen#{Id => true})]
    end.

-spec process_candidates([binary()], binary(), map(), integer(), map()) -> map().
process_candidates([], _OwnerId, Summary, _Deadline, _Adapter) -> Summary;
process_candidates([TaskId | Rest], OwnerId, Summary, Deadline, Adapter) ->
    case remaining_ms(Deadline) of
        0 -> Summary#{deadline_exhausted => true};
        _ ->
    Claim = maps:get(claim, Adapter),
    Summary1 = case Claim(TaskId, OwnerId,
            slg_scheduler_config:task_lease_seconds()) of
        {ok, Task} ->
            RemoveIndex = maps:get(remove_index, Adapter),
            ignore(RemoveIndex(TaskId)),
            DispatchTask = Task#{scheduler_owner_id => OwnerId},
            Dispatch = maps:get(dispatch, Adapter),
            Retry = maps:get(retry, Adapter),
            DispatchBudget = min(slg_scheduler_config:task_dispatch_timeout_ms(),
                max(0, remaining_ms(Deadline) - ?RETRY_RESERVE_MS)),
            case DispatchBudget > 0 andalso Dispatch(DispatchTask, DispatchBudget) of
                {ok, _Pid} ->
                    slg_scheduler_metrics:task(dispatched),
                    Summary#{claimed := maps:get(claimed, Summary) + 1,
                        dispatched := maps:get(dispatched, Summary) + 1};
                false ->
                    _ = retry_and_index(TaskId, OwnerId, cycle_deadline, Retry, Adapter),
                    Summary#{claimed := maps:get(claimed, Summary) + 1,
                        retried := maps:get(retried, Summary) + 1,
                        deadline_exhausted => true};
                {error, DispatchReason} ->
                    _ = retry_and_index(TaskId, OwnerId,
                        {task_not_accepted, DispatchReason}, Retry, Adapter),
                    slg_scheduler_metrics:task(no_subscriber),
                    Summary#{claimed := maps:get(claimed, Summary) + 1,
                        retried := maps:get(retried, Summary) + 1}
            end;
        {error, _Reason} -> Summary
    end,
    case maps:get(deadline_exhausted, Summary1, false) of
        true -> Summary1;
        false -> process_candidates(Rest, OwnerId, Summary1, Deadline, Adapter)
    end
    end.

-spec retry_and_index(binary(), binary(), term(),
    fun((binary(), binary(), term()) -> term()), map()) -> ok.
retry_and_index(TaskId, OwnerId, Reason, Retry, Adapter) ->
    case Retry(TaskId, OwnerId, Reason) of
        {ok, pending} ->
            TaskState = maps:get(task_state, Adapter),
            IndexAdd = maps:get(index_add, Adapter),
            case TaskState(TaskId) of
                {ok, #{deadline := Deadline}} -> ignore(IndexAdd(TaskId, Deadline));
                _ -> ok
            end,
            ok;
        {ok, failed} ->
            RemoveIndex = maps:get(remove_index, Adapter),
            ignore(RemoveIndex(TaskId));
        _ -> ok
    end.

-spec ignore(term()) -> ok.
ignore(_Value) -> ok.

-spec production_adapter() -> map().
production_adapter() -> #{claim => fun slg_store_api:claim_task/3,
    dispatch => fun slg_scheduler_bus:dispatch_task/2,
    retry => fun slg_store_api:retry_task/3,
    remove_index => fun slg_store_api:task_index_remove/1,
    task_state => fun slg_store_api:task_state/1,
    index_add => fun slg_store_api:task_index_add/2}.

-spec remaining_ms(integer()) -> non_neg_integer().
remaining_ms(Deadline) -> max(0, Deadline - erlang:monotonic_time(millisecond)).

-ifdef(TEST).
process_candidates_for_test(Candidates, OwnerId, Summary, BudgetMs, Adapter) ->
    process_candidates(Candidates, OwnerId, Summary,
        erlang:monotonic_time(millisecond) + BudgetMs, Adapter).
-endif.
