-module(slg_store_partition_lease).

%% @doc Partition lease 的 MySQL 权威 adapter 与 Redis route hint 投影。
%% Redis 丢失、损坏或不可用只触发 MySQL 回查；它永远不能领取租约或生成 epoch。

-export([acquire/3, renew/4, fence/3, route/1, scan_and_rebuild/2,
    decide/2, encode_route/1, decode_route/1, cache_ttl/2, resolve_route/4,
    age_route/1, cache_and_age/2]).

-type partition_id() :: {pos_integer(), non_neg_integer(), non_neg_integer()}.
-type route() :: #{partition_id := partition_id(), owner_id := binary(),
    epoch := pos_integer(), remaining_seconds => non_neg_integer(),
    observed_at_ms => integer()}.

-export_type([partition_id/0, route/0]).

-define(MAX_OWNER_BYTES, 128).
-define(MAX_LEASE_SECONDS, 300).
-define(MAX_SCAN_LIMIT, 500).

-spec acquire(partition_id(), binary(), pos_integer()) -> {ok, route()} | {error, map()}.
acquire(PartitionId, OwnerId, Duration) ->
    case validate(PartitionId, OwnerId, Duration) of
        ok ->
            StartedAt = erlang:monotonic_time(millisecond),
            Result = normalize(slg_store_api:transaction(fun(Tx) ->
                acquire_tx(Tx, PartitionId, OwnerId, Duration)
            end), partition_lease_acquire_failed),
            cache_after_commit(Result, StartedAt);
        {error, Error} -> {error, Error}
    end.

-spec renew(partition_id(), binary(), pos_integer(), pos_integer()) ->
    {ok, route()} | {error, map()}.
renew(PartitionId, OwnerId, Epoch, Duration) when is_integer(Epoch), Epoch > 0 ->
    case validate(PartitionId, OwnerId, Duration) of
        ok ->
            StartedAt = erlang:monotonic_time(millisecond),
            Result = normalize(slg_store_api:transaction(fun(Tx) ->
                renew_tx(Tx, PartitionId, OwnerId, Epoch, Duration)
            end), partition_lease_renew_failed),
            cache_after_commit(Result, StartedAt);
        {error, Error} -> {error, Error}
    end;
renew(_PartitionId, _OwnerId, _Epoch, _Duration) -> validation(invalid_partition_epoch).

%% @doc 第 10 周只暴露无领域副作用的 fencing 边界。未来权威写事务必须在同一行锁
%% 事务内执行领域 UPDATE，并让最后一条领域 SQL 再携带同一 owner/epoch/有效期条件。
-spec fence(partition_id(), binary(), pos_integer()) -> {ok, pos_integer()} | {error, map()}.
fence(PartitionId, OwnerId, Epoch) when is_integer(Epoch), Epoch > 0 ->
    case validate_identity(PartitionId, OwnerId) of
        ok -> normalize(slg_store_api:transaction(fun(Tx) ->
            case select_matching_fence(Tx, PartitionId, OwnerId, Epoch) of
                {ok, Epoch} -> select_matching_fence(Tx, PartitionId, OwnerId, Epoch);
                {error, Error} -> {error, Error}
            end
        end), partition_fence_failed);
        {error, Error} -> {error, Error}
    end;
fence(_PartitionId, _OwnerId, _Epoch) -> validation(invalid_partition_epoch).

-spec route(partition_id()) -> {ok, route()} | {error, map()}.
route(PartitionId) ->
    case validate_partition_id(PartitionId) of
        ok ->
            case resolve_route(PartitionId, cache_get(PartitionId),
                    fun() -> lookup_mysql(PartitionId) end,
                    fun(Route) -> best_effort_cache(Route) end) of
                %% monotonic 观察点只服务本节点耗时扣减，不能越过公开路由边界。
                {ok, Route} -> {ok, maps:remove(observed_at_ms, Route)};
                {error, Error} -> {error, Error}
            end;
        {error, Error} -> {error, Error}
    end.

%% @doc keyset 分页有界扫描有效租约，并 best-effort 重建 Redis。After 使用稳定三元 ID，
%% 不暴露数据库游标或连接；调用方可用 next 继续下一页。
-spec scan_and_rebuild(undefined | partition_id(), pos_integer()) ->
    {ok, #{routes := [route()], next := undefined | partition_id()}} | {error, map()}.
scan_and_rebuild(After, Limit) when is_integer(Limit), Limit > 0, Limit =< ?MAX_SCAN_LIMIT ->
    case validate_after(After) of
        ok ->
            StartedAt = now_ms(),
            case normalize(scan_mysql(After, Limit), partition_route_scan_failed) of
                {ok, Routes} ->
                    ObservedRoutes = [Route#{observed_at_ms => StartedAt} || Route <- Routes],
                    %% 同一页的后部 route 不能复用扫描完成时的 remaining；逐条回填后再次
                    %% 按共同观察点扣除累计 Redis I/O，耗尽的 route 不再对外返回。
                    AgedRoutes0 = [cache_and_age(Route, fun best_effort_cache/1)
                        || Route <- ObservedRoutes],
                    AgedRoutes = [Route || Route = #{remaining_seconds := Remaining}
                        <- AgedRoutes0, Remaining > 0],
                    Next = case length(Routes) =:= Limit of
                        true -> maps:get(partition_id, lists:last(Routes));
                        false -> undefined
                    end,
                    {ok, #{routes => [maps:remove(observed_at_ms, Route)
                        || Route <- AgedRoutes], next => Next}};
                {error, Error} -> {error, Error}
            end;
        {error, Error} -> {error, Error}
    end;
scan_and_rebuild(_After, _Limit) -> validation(invalid_partition_scan_limit).

%% @doc 纯决策函数：有效同 owner 续期不增 epoch；任何过期接管都递增；有效他 owner 拒绝。
-spec decide(undefined | map(), binary()) ->
    {acquire | renew | takeover, pos_integer()} | {error, map()}.
decide(undefined, _OwnerId) -> {acquire, 1};
decide(#{owner_id := OwnerId, epoch := Epoch, active := true}, OwnerId) -> {renew, Epoch};
decide(#{epoch := Epoch, active := false}, _OwnerId) -> {takeover, Epoch + 1};
decide(#{active := true}, _OwnerId) -> not_owner(partition_lease_held);
decide(_Existing, _OwnerId) -> internal(invalid_partition_lease).

-spec encode_route(route()) -> binary().
encode_route(#{partition_id := {WorldId, PX, PY}, owner_id := OwnerId, epoch := Epoch})
        when WorldId > 0, PX >= 0, PY >= 0, Epoch > 0, is_binary(OwnerId),
        byte_size(OwnerId) > 0, byte_size(OwnerId) =< ?MAX_OWNER_BYTES ->
    <<1:8, WorldId:64/unsigned-big, PX:32/unsigned-big, PY:32/unsigned-big,
        Epoch:64/unsigned-big, (byte_size(OwnerId)):8, OwnerId/binary>>.

-spec decode_route(term()) -> {ok, route()} | {error, invalid_route_cache}.
decode_route(<<1:8, WorldId:64/unsigned-big, PX:32/unsigned-big, PY:32/unsigned-big,
        Epoch:64/unsigned-big, OwnerSize:8, OwnerId:OwnerSize/binary>>)
        when WorldId > 0, Epoch > 0, OwnerSize > 0, OwnerSize =< ?MAX_OWNER_BYTES ->
    {ok, #{partition_id => {WorldId, PX, PY}, owner_id => OwnerId, epoch => Epoch}};
decode_route(_Value) -> {error, invalid_route_cache}.

-spec cache_ttl(non_neg_integer(), pos_integer()) -> non_neg_integer().
cache_ttl(RemainingSeconds, MaxTtl) when is_integer(RemainingSeconds), RemainingSeconds >= 0,
        is_integer(MaxTtl), MaxTtl > 0 ->
    min(RemainingSeconds, MaxTtl).

%% @doc cache miss、损坏和 Redis 错误统一回查 MySQL；只有 MySQL 结果可以回填 hint。
-spec resolve_route(partition_id(), term(), fun(() -> {ok, route()} | {error, map()}),
    fun((route()) -> term())) ->
    {ok, route()} | {error, map()}.
resolve_route(PartitionId, {ok, Encoded}, MysqlLookup, CachePut) when is_binary(Encoded) ->
    case decode_route(Encoded) of
        {ok, #{partition_id := PartitionId} = Route} -> {ok, Route};
        {ok, _WrongPartition} -> mysql_fallback(MysqlLookup, CachePut);
        {error, invalid_route_cache} -> mysql_fallback(MysqlLookup, CachePut)
    end;
resolve_route(_PartitionId, _MissOrError, MysqlLookup, CachePut) ->
    mysql_fallback(MysqlLookup, CachePut).

-spec acquire_tx(slg_store_api:tx(), partition_id(), binary(), pos_integer()) ->
    {ok, route()} | {error, term()}.
acquire_tx(Tx, PartitionId = {WorldId, PX, PY}, OwnerId, Duration) ->
    Seed = <<"INSERT IGNORE INTO partition_leases "
        "(world_id, partition_x, partition_y, owner_instance_id, epoch, lease_until) "
        "VALUES (?, ?, ?, ?, 1, TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)))">>,
    case slg_store_api:query(Tx, Seed, [WorldId, PX, PY, OwnerId, Duration]) of
        ok ->
            case select_locked(Tx, PartitionId) of
                {ok, Existing} -> apply_decision(Tx, PartitionId, OwnerId, Duration,
                    Existing, decide(Existing, OwnerId));
                {error, Error} -> {error, Error}
            end;
        {error, Error} -> {error, Error}
    end.

-spec apply_decision(slg_store_api:tx(), partition_id(), binary(), pos_integer(), map(), term()) ->
    {ok, route()} | {error, term()}.
apply_decision(Tx, PartitionId, OwnerId, Duration, _Existing, {renew, Epoch}) ->
    guarded_renew(Tx, PartitionId, OwnerId, Epoch, Duration);
apply_decision(Tx, PartitionId, OwnerId, Duration,
        #{owner_id := OldOwner, epoch := OldEpoch}, {takeover, NewEpoch}) ->
    guarded_takeover(Tx, PartitionId, OldOwner, OldEpoch, OwnerId, NewEpoch, Duration);
apply_decision(_Tx, _PartitionId, _OwnerId, _Duration, _Existing, {error, Error}) ->
    {error, Error};
apply_decision(_Tx, _PartitionId, _OwnerId, _Duration, _Existing, _Decision) ->
    internal(invalid_partition_lease_decision).

-spec renew_tx(slg_store_api:tx(), partition_id(), binary(), pos_integer(), pos_integer()) ->
    {ok, route()} | {error, term()}.
renew_tx(Tx, PartitionId, OwnerId, Epoch, Duration) ->
    case select_locked(Tx, PartitionId) of
        {ok, #{owner_id := OwnerId, epoch := Epoch, active := true}} ->
            guarded_renew(Tx, PartitionId, OwnerId, Epoch, Duration);
        {ok, _Other} -> not_owner(partition_lease_lost);
        {error, Error} -> {error, Error}
    end.

-spec guarded_renew(slg_store_api:tx(), partition_id(), binary(), pos_integer(), pos_integer()) ->
    {ok, route()} | {error, term()}.
guarded_renew(Tx, PartitionId = {WorldId, PX, PY}, OwnerId, Epoch, Duration) ->
    Sql = <<"UPDATE partition_leases SET "
        "lease_until = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), version = version + 1 "
        "WHERE world_id = ? AND partition_x = ? AND partition_y = ? "
        "AND owner_instance_id = ? AND epoch = ? AND lease_until > UTC_TIMESTAMP(6)">>,
    case slg_store_api:query(Tx, Sql, [Duration, WorldId, PX, PY, OwnerId, Epoch]) of
        ok -> select_expected(Tx, PartitionId, OwnerId, Epoch);
        {error, Error} -> {error, Error}
    end.

-spec guarded_takeover(slg_store_api:tx(), partition_id(), binary(), pos_integer(), binary(),
    pos_integer(), pos_integer()) -> {ok, route()} | {error, term()}.
guarded_takeover(Tx, PartitionId = {WorldId, PX, PY}, OldOwner, OldEpoch,
        OwnerId, NewEpoch, Duration) ->
    Sql = <<"UPDATE partition_leases SET owner_instance_id = ?, epoch = ?, "
        "lease_until = TIMESTAMPADD(SECOND, ?, UTC_TIMESTAMP(6)), version = version + 1 "
        "WHERE world_id = ? AND partition_x = ? AND partition_y = ? "
        "AND owner_instance_id = ? AND epoch = ? AND lease_until <= UTC_TIMESTAMP(6)">>,
    Params = [OwnerId, NewEpoch, Duration, WorldId, PX, PY, OldOwner, OldEpoch],
    case slg_store_api:query(Tx, Sql, Params) of
        ok -> select_expected(Tx, PartitionId, OwnerId, NewEpoch);
        {error, Error} -> {error, Error}
    end.

-spec select_locked(slg_store_api:tx(), partition_id()) -> {ok, map()} | {error, term()}.
select_locked(Tx, PartitionId = {WorldId, PX, PY}) ->
    Sql = <<"SELECT owner_instance_id, epoch, lease_until > UTC_TIMESTAMP(6), "
        "CAST(GREATEST(0, TIMESTAMPDIFF(MICROSECOND, UTC_TIMESTAMP(6), lease_until) "
        "DIV 1000000) AS UNSIGNED) FROM partition_leases "
        "WHERE world_id = ? AND partition_x = ? AND partition_y = ? FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [WorldId, PX, PY]) of
        {ok, _Columns, [[Owner, Epoch, Active, Remaining]]} ->
            {ok, #{partition_id => PartitionId, owner_id => to_binary(Owner), epoch => Epoch,
                active => Active =:= 1, remaining_seconds => Remaining}};
        {ok, _Columns, []} -> internal(partition_lease_missing);
        {error, Error} -> {error, Error};
        _ -> internal(invalid_partition_lease)
    end.

-spec select_expected(slg_store_api:tx(), partition_id(), binary(), pos_integer()) ->
    {ok, route()} | {error, term()}.
select_expected(Tx, PartitionId, OwnerId, Epoch) ->
    case select_locked(Tx, PartitionId) of
        {ok, Route = #{owner_id := OwnerId, epoch := Epoch, active := true}} ->
            {ok, maps:remove(active, Route)};
        {ok, _Other} -> not_owner(partition_lease_lost);
        {error, Error} -> {error, Error}
    end.

-spec select_matching_fence(slg_store_api:tx(), partition_id(), binary(), pos_integer()) ->
    {ok, pos_integer()} | {error, term()}.
select_matching_fence(Tx, {WorldId, PX, PY}, OwnerId, Epoch) ->
    Sql = <<"SELECT epoch FROM partition_leases WHERE world_id = ? AND partition_x = ? "
        "AND partition_y = ? AND owner_instance_id = ? AND epoch = ? "
        "AND lease_until > UTC_TIMESTAMP(6) FOR UPDATE">>,
    case slg_store_api:query(Tx, Sql, [WorldId, PX, PY, OwnerId, Epoch]) of
        {ok, _Columns, [[Epoch]]} -> {ok, Epoch};
        {ok, _Columns, []} -> not_owner(partition_fence_rejected);
        {error, Error} -> {error, Error};
        _ -> internal(invalid_partition_fence)
    end.

-spec lookup_mysql(partition_id()) -> {ok, route()} | {error, map()}.
lookup_mysql(PartitionId = {WorldId, PX, PY}) ->
    StartedAt = now_ms(),
    Sql = <<"SELECT owner_instance_id, epoch, "
        "CAST(GREATEST(0, TIMESTAMPDIFF(MICROSECOND, UTC_TIMESTAMP(6), lease_until) "
        "DIV 1000000) AS UNSIGNED) FROM partition_leases "
        "WHERE world_id = ? AND partition_x = ? AND partition_y = ? "
        "AND lease_until > UTC_TIMESTAMP(6)">>,
    case normalize_query(slg_store_api:query(Sql, [WorldId, PX, PY]),
            partition_route_lookup_failed) of
        {ok, [[Owner, Epoch, Remaining]]} -> {ok, #{partition_id => PartitionId,
            owner_id => to_binary(Owner), epoch => Epoch, remaining_seconds => Remaining,
            observed_at_ms => StartedAt}};
        {ok, []} -> not_owner(partition_unowned);
        {ok, _Rows} -> internal(invalid_partition_route);
        {error, Error} -> {error, Error}
    end.

-spec scan_mysql(undefined | partition_id(), pos_integer()) -> term().
scan_mysql(undefined, Limit) ->
    Sql = <<"SELECT world_id, partition_x, partition_y, owner_instance_id, epoch, "
        "CAST(GREATEST(0, TIMESTAMPDIFF(MICROSECOND, UTC_TIMESTAMP(6), lease_until) "
        "DIV 1000000) AS UNSIGNED) FROM partition_leases "
        "WHERE lease_until > UTC_TIMESTAMP(6) "
        "ORDER BY world_id, partition_x, partition_y LIMIT ?">>,
    rows_to_routes(slg_store_api:query(Sql, [Limit]));
scan_mysql({WorldId, PX, PY}, Limit) ->
    Sql = <<"SELECT world_id, partition_x, partition_y, owner_instance_id, epoch, "
        "CAST(GREATEST(0, TIMESTAMPDIFF(MICROSECOND, UTC_TIMESTAMP(6), lease_until) "
        "DIV 1000000) AS UNSIGNED) FROM partition_leases "
        "WHERE lease_until > UTC_TIMESTAMP(6) AND "
        "(world_id > ? OR (world_id = ? AND partition_x > ?) OR "
        "(world_id = ? AND partition_x = ? AND partition_y > ?)) "
        "ORDER BY world_id, partition_x, partition_y LIMIT ?">>,
    rows_to_routes(slg_store_api:query(Sql,
        [WorldId, WorldId, PX, WorldId, PX, PY, Limit])).

-spec rows_to_routes(term()) -> term().
rows_to_routes({ok, _Columns, Rows}) -> {ok, [#{partition_id => {WorldId, PX, PY},
    owner_id => to_binary(Owner), epoch => Epoch, remaining_seconds => Remaining}
    || [WorldId, PX, PY, Owner, Epoch, Remaining] <- Rows]};
rows_to_routes(Other) -> Other.

-spec cache_get(partition_id()) -> term().
cache_get(PartitionId) ->
    case slg_store_api:redis([<<"GET">>, cache_key(PartitionId)]) of
        {ok, undefined} -> miss;
        Result -> Result
    end.

-spec cache_after_commit({ok, route()} | {error, map()}, integer()) ->
    {ok, route()} | {error, map()}.
cache_after_commit({ok, Route}, StartedAt) ->
    %% observed_at 取事务开始前的保守时间点；Redis 返回后再 age 一次，避免 manager
    %% 从过时 remaining 重新起算本地 deadline。
    {ok, cache_and_age(Route#{observed_at_ms => StartedAt}, fun best_effort_cache/1)};
cache_after_commit(Result, _StartedAt) -> Result.

%% @doc 以本节点 monotonic 观察点计算当前剩余租期。该字段只在同节点短调用链中使用，
%% 不进入 MySQL、Redis codec 或跨节点消息。
-spec age_route(route()) -> route().
age_route(Route = #{remaining_seconds := Remaining, observed_at_ms := ObservedAt}) ->
    Now = now_ms(),
    ElapsedMs = max(0, Now - ObservedAt),
    ElapsedSeconds = (ElapsedMs + 999) div 1000,
    %% 每一跳只从上一次观察点扣减增量；若保留旧 observed_at，manager 会把 MySQL/Redis
    %% 已经扣过的耗时再次扣除。向下取整租期后同步 rebase 仍保持 deadline 不越过权威租约。
    Route#{remaining_seconds := max(0, Remaining - ElapsedSeconds),
        observed_at_ms := Now};
age_route(Route) -> Route.

%% @doc CachePut 可以是 Redis，也可以是测试注入的慢 I/O。写前和返回后都从原始观察点
%% 计算，但每次结果都会 rebase；写前已耗尽则不调用 Redis，返回后耗尽则调用方不得授予
%% write_owner，manager 后续只扣 cache 返回后的新增耗时。
-spec cache_and_age(route(), fun((route()) -> term())) -> route().
cache_and_age(Route, CachePut) ->
    Before = age_route(Route),
    case maps:get(remaining_seconds, Before, 0) > 0 of
        true -> _ = CachePut(Before);
        false -> ok
    end,
    age_route(Route).

-spec best_effort_cache(route()) -> ok.
best_effort_cache(Route = #{remaining_seconds := Remaining}) ->
    %% Redis 命令最迟可在 query timeout 边界才生效；预扣完整 timeout 后再设置 EX，
    %% 从而 cache TTL 即使经历最坏网络等待也不会越过 MySQL lease_until。
    TimeoutSafety = (slg_store_config:query_timeout() + 999) div 1000,
    Ttl = cache_ttl(max(0, Remaining - TimeoutSafety), route_cache_max_ttl()),
    case Ttl > 0 of
        true ->
            _ = slg_store_api:redis([<<"SET">>, cache_key(maps:get(partition_id, Route)),
                encode_route(Route), <<"EX">>, integer_to_binary(Ttl)]),
            ok;
        false -> ok
    end.

-spec mysql_fallback(fun(() -> {ok, route()} | {error, map()}), fun((route()) -> term())) ->
    {ok, route()} | {error, map()}.
mysql_fallback(MysqlLookup, CachePut) ->
    case MysqlLookup() of
        {ok, Route} ->
            case cache_and_age(Route, CachePut) of
                #{remaining_seconds := Remaining} = Aged when Remaining > 0 -> {ok, Aged};
                _Expired -> not_owner(partition_unowned)
            end;
        {error, Error} -> {error, Error}
    end.

-spec cache_key(partition_id()) -> binary().
cache_key({WorldId, PX, PY}) -> iolist_to_binary([route_namespace(), $:,
    integer_to_binary(WorldId), $:, integer_to_binary(PX), $:, integer_to_binary(PY)]).

-spec route_namespace() -> binary().
route_namespace() ->
    case application:get_env(slg_store, partition_route_namespace,
            <<"slg:world:route:v1">>) of
        Value when is_binary(Value), byte_size(Value) > 0, byte_size(Value) =< 128 -> Value;
        Value when is_list(Value) -> unicode:characters_to_binary(Value);
        _ -> <<"slg:world:route:v1">>
    end.

-spec route_cache_max_ttl() -> pos_integer().
route_cache_max_ttl() ->
    case application:get_env(slg_store, partition_route_max_ttl_seconds, 15) of
        Value when is_integer(Value), Value > 0, Value =< ?MAX_LEASE_SECONDS -> Value;
        _ -> 15
    end.

-spec validate(partition_id(), binary(), term()) -> ok | {error, map()}.
validate(PartitionId, OwnerId, Duration) when is_integer(Duration), Duration > 0,
        Duration =< ?MAX_LEASE_SECONDS -> validate_identity(PartitionId, OwnerId);
validate(_PartitionId, _OwnerId, _Duration) -> validation(invalid_partition_lease_duration).

-spec validate_identity(partition_id(), binary()) -> ok | {error, map()}.
validate_identity(PartitionId, OwnerId) when is_binary(OwnerId), byte_size(OwnerId) > 0,
        byte_size(OwnerId) =< ?MAX_OWNER_BYTES -> validate_partition_id(PartitionId);
validate_identity(_PartitionId, _OwnerId) -> validation(invalid_partition_owner).

-spec validate_partition_id(term()) -> ok | {error, map()}.
validate_partition_id({WorldId, PX, PY}) when is_integer(WorldId), WorldId > 0,
        is_integer(PX), PX >= 0, is_integer(PY), PY >= 0,
        PX =< 16#FFFFFFFF, PY =< 16#FFFFFFFF -> ok;
validate_partition_id(_PartitionId) -> validation(invalid_partition_id).

-spec validate_after(term()) -> ok | {error, map()}.
validate_after(undefined) -> ok;
validate_after(PartitionId) -> validate_partition_id(PartitionId).

-spec normalize(term(), atom()) -> {ok, term()} | {error, map()}.
normalize({ok, Value}, _Fallback) -> {ok, Value};
normalize({error, #{class := not_owner} = Error}, _Fallback) -> {error, Error};
normalize({error, #{class := validation} = Error}, _Fallback) -> {error, Error};
normalize({error, StoreError}, Fallback) when is_map(StoreError) ->
    case maps:get(retryable, StoreError, false) of
        true -> retryable(Fallback);
        false -> internal(Fallback)
    end;
normalize(_Other, Fallback) -> internal(Fallback).

-spec normalize_query(term(), atom()) -> {ok, term()} | {error, map()}.
normalize_query({ok, _Columns, Rows}, _Fallback) -> {ok, Rows};
normalize_query({error, Error}, Fallback) -> normalize({error, Error}, Fallback);
normalize_query(_Other, Fallback) -> internal(Fallback).

-spec validation(atom()) -> {error, map()}.
validation(Code) -> {error, #{class => validation, code => Code, retryable => false}}.
-spec not_owner(atom()) -> {error, map()}.
not_owner(Code) -> {error, #{class => not_owner, code => Code, retryable => true}}.
-spec retryable(atom()) -> {error, map()}.
retryable(Code) -> {error, #{class => retryable, code => Code, retryable => true}}.
-spec internal(atom()) -> {error, map()}.
internal(Code) -> {error, #{class => internal, code => Code, retryable => false}}.

-spec now_ms() -> integer().
now_ms() ->
    case application:get_env(slg_store, partition_lease_clock_module, undefined) of
        undefined -> erlang:monotonic_time(millisecond);
        Module when is_atom(Module) -> Module:monotonic_ms()
    end.

-spec to_binary(term()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).
