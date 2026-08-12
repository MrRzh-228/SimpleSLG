-module(slg_scheduler_task_job).

%% @doc 运行在临时受监督进程中的有界 task 发现与投递编排。
%% 每轮无条件扫描 MySQL，Redis 只提供额外候选；扫描到的 MySQL task 会补写 ZSet，
%% 所以 Redis 丢键或事务内 enqueue 未建索引都不能让权威 task 饿死。

-export([run/2, merge_candidates/4]).

-spec run(binary(), boolean()) -> {{ok, map()} | {error, term()}, boolean()}.
run(OwnerId, PreferMysql) ->
    try
        BatchSize = slg_scheduler_config:batch_size(),
        Recovery = recover_and_index(BatchSize),
        {Candidates, NextPreferMysql} = candidates(BatchSize, PreferMysql),
        Summary0 = #{recovered => length(Recovery), candidates => length(Candidates),
            claimed => 0, dispatched => 0, retried => 0},
        Summary = process_candidates(Candidates, OwnerId, Summary0),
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

-spec process_candidates([binary()], binary(), map()) -> map().
process_candidates([], _OwnerId, Summary) -> Summary;
process_candidates([TaskId | Rest], OwnerId, Summary) ->
    Summary1 = case slg_store_api:claim_task(TaskId, OwnerId,
            slg_scheduler_config:task_lease_seconds()) of
        {ok, Task} ->
            ignore(slg_store_api:task_index_remove(TaskId)),
            DispatchTask = Task#{scheduler_owner_id => OwnerId},
            case slg_scheduler_bus:dispatch_task(DispatchTask) of
                {ok, _Pid} ->
                    slg_scheduler_metrics:task(dispatched),
                    Summary#{claimed := maps:get(claimed, Summary) + 1,
                        dispatched := maps:get(dispatched, Summary) + 1};
                {error, no_subscribers} ->
                    _ = retry_and_index(TaskId, OwnerId, no_task_subscriber),
                    slg_scheduler_metrics:task(no_subscriber),
                    Summary#{claimed := maps:get(claimed, Summary) + 1,
                        retried := maps:get(retried, Summary) + 1}
            end;
        {error, _Reason} -> Summary
    end,
    process_candidates(Rest, OwnerId, Summary1).

-spec retry_and_index(binary(), binary(), term()) -> ok.
retry_and_index(TaskId, OwnerId, Reason) ->
    case slg_store_api:retry_task(TaskId, OwnerId, Reason) of
        {ok, pending} ->
            case slg_store_api:task_state(TaskId) of
                {ok, #{deadline := Deadline}} -> ignore(slg_store_api:task_index_add(TaskId, Deadline));
                _ -> ok
            end,
            ok;
        {ok, failed} -> ignore(slg_store_api:task_index_remove(TaskId));
        _ -> ok
    end.

-spec ignore(term()) -> ok.
ignore(_Value) -> ok.
