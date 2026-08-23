-module(slg_store_migrator).

%% @doc 串行执行只前向演进的 SQL migration。
%% MySQL advisory lock 防止多个运维实例并发迁移，checksum 防止已发布脚本被静默改写。

-export([run/0, migrations/1, schema_status/0, schema_state/2]).

-ifdef(TEST).
-export([canonical_columns/1, canonical_foreign_key_rules/2,
    validate_baseline_versions/2, canonical_check_clause/1]).
-endif.

-type migration() :: #{version := non_neg_integer(), name := binary(), path := file:filename_all()}.

-spec run() -> {ok, [non_neg_integer()]} | {error, term()}.
run() ->
    try slg_store_pool:checkout_mysql() of
        {ok, Lease} ->
            try with_lock(slg_store_pool:connection(Lease))
            after slg_store_pool:release(Lease)
            end;
        {error, unavailable} -> unavailable();
        {error, busy} -> {error, slg_store_error:busy(mysql)}
    catch
        exit:_ -> unavailable();
        error:_ -> {error, migration_internal_error}
    end.

%% @doc readiness 只在连接可用且数据库 migration 版本、checksum 与当前代码完全一致时成立。
%% 该检查不修改 schema，业务节点可以安全调用。
-spec schema_status() -> ready | missing | pending | incompatible | checksum_mismatch | unavailable.
schema_status() ->
    try slg_store_pool:checkout_mysql() of
        {ok, Lease} ->
            try schema_status(slg_store_pool:connection(Lease))
            after slg_store_pool:release(Lease)
            end;
        {error, _Reason} -> unavailable
    catch
        _:_ -> unavailable
    end.

%% @doc 对比当前代码要求的 version/checksum 与数据库事实；额外版本表示二进制落后，禁止 ready。
-spec schema_state(#{non_neg_integer() => binary()}, #{non_neg_integer() => binary()}) ->
    ready | pending | incompatible | checksum_mismatch.
schema_state(Expected, Applied) when is_map(Expected), is_map(Applied) ->
    ExpectedVersions = maps:keys(Expected),
    AppliedVersions = maps:keys(Applied),
    case AppliedVersions -- ExpectedVersions of
        [_ | _] -> incompatible;
        [] ->
            case [Version || Version <- ExpectedVersions,
                    maps:is_key(Version, Applied),
                    maps:get(Version, Expected) =/= maps:get(Version, Applied)] of
                [_ | _] -> checksum_mismatch;
                [] ->
                    case ExpectedVersions -- AppliedVersions of
                        [] -> ready;
                        [_ | _] -> pending
                    end
            end
    end.

-ifdef(TEST).
%% @doc 阶段 migration CT 必须从连续且精确的上一基线开始；空库、缺口或混入本阶段版本
%% 都应在执行任何 DDL 前失败。checksum 信任由 schema_status/0 另行与当前脚本核对。
-spec validate_baseline_versions([pos_integer()], pos_integer()) -> ok | {error, term()}.
validate_baseline_versions(Versions, BaselineVersion)
        when is_list(Versions), is_integer(BaselineVersion), BaselineVersion > 0 ->
    case Versions =:= lists:seq(1, BaselineVersion) of
        true -> ok;
        false -> {error, {invalid_migration_baseline, BaselineVersion, Versions}}
    end;
validate_baseline_versions(Versions, BaselineVersion) ->
    {error, {invalid_migration_baseline, BaselineVersion, Versions}}.
-endif.

-spec migrations(file:filename_all()) -> {ok, [migration()]} | {error, term()}.
migrations(Directory) ->
    Paths = filelib:wildcard(filename:join(Directory, "*.sql")),
    try
        Parsed = [parse_path(Path) || Path <- Paths],
        Versions = [maps:get(version, Migration) || Migration <- Parsed],
        case length(Versions) =:= length(lists:usort(Versions)) of
            true -> {ok, lists:sort(fun compare_migrations/2, Parsed)};
            false -> {error, duplicate_migration_version}
        end
    catch
        error:Reason -> {error, Reason}
    end.

-spec with_lock(pid()) -> {ok, [non_neg_integer()]} | {error, term()}.
with_lock(Connection) ->
    %% 锁绑定当前 MySQL session，因此迁移期间必须独占同一个 pool lease 和连接。
    case mysql:query(Connection, <<"SELECT GET_LOCK('slg_schema_migration', 10)">>) of
        {ok, _Columns, [[1]]} ->
            try migrate(Connection)
            after
                _ = mysql:query(Connection, <<"SELECT RELEASE_LOCK('slg_schema_migration')">>)
            end;
        {ok, _Columns, _Rows} -> {error, migration_lock_timeout};
        {error, Reason} -> {error, {migration_lock_failed, safe_reason(Reason)}}
    end.

-spec migrate(pid()) -> {ok, [non_neg_integer()]} | {error, term()}.
migrate(Connection) ->
    case ensure_migration_table(Connection) of
        ok -> load_and_apply(Connection);
        {error, Reason} -> {error, {migration_table_failed, Reason}}
    end.

-spec load_and_apply(pid()) -> {ok, [non_neg_integer()]} | {error, term()}.
load_and_apply(Connection) ->
    case migration_directory() of
        {error, Reason} -> {error, Reason};
        {ok, Directory} ->
            case migrations(Directory) of
                {ok, Migrations} ->
                    case applied(Connection) of
                        {ok, Applied} -> apply_all(Connection, Migrations, Applied, []);
                        {error, Reason} -> {error, {migration_state_failed, Reason}}
                    end;
                {error, Reason} -> {error, Reason}
            end
    end.

%% @doc release 默认从应用 priv 读取；测试可显式指向同一工作区 migration，
%% 避免 rebar3 CT 临时拷贝缺少 priv 时静默把旧 schema 当作最新。
-spec migration_directory() -> {ok, file:filename_all()} | {error, term()}.
migration_directory() ->
    case application:get_env(slg_store, migration_directory, default) of
        Directory when is_list(Directory); is_binary(Directory) -> {ok, Directory};
        default ->
            case code:priv_dir(slg_store) of
                {error, Reason} -> {error, {priv_dir_unavailable, Reason}};
                PrivDirectory -> {ok, filename:join(PrivDirectory, "migrations")}
            end;
        _ -> {error, invalid_migration_directory}
    end.

-spec ensure_migration_table(pid()) -> ok | {error, term()}.
ensure_migration_table(Connection) ->
    Sql = <<"CREATE TABLE IF NOT EXISTS schema_migrations ("
        "version BIGINT UNSIGNED NOT NULL PRIMARY KEY, "
        "name VARCHAR(255) NOT NULL, "
        "checksum BINARY(32) NOT NULL, "
        "applied_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci">>,
    case mysql:query(Connection, Sql) of
        ok -> ok;
        {error, Reason} -> {error, safe_reason(Reason)}
    end.

-spec applied(pid()) -> {ok, map()} | {error, term()}.
applied(Connection) ->
    case mysql:query(Connection, <<"SELECT version, checksum FROM schema_migrations">>) of
        {ok, _Columns, Rows} ->
            {ok, maps:from_list([{Version, Checksum} || [Version, Checksum] <- Rows])};
        {error, Reason} -> {error, safe_reason(Reason)}
    end.

-spec apply_all(pid(), [migration()], map(), [non_neg_integer()]) ->
    {ok, [non_neg_integer()]} | {error, term()}.
apply_all(_Connection, [], _Applied, Versions) -> {ok, lists:reverse(Versions)};
apply_all(Connection, [Migration | Rest], Applied, Versions) ->
    Version = maps:get(version, Migration),
    case file:read_file(maps:get(path, Migration)) of
        {ok, Sql} -> apply_loaded(Connection, Migration, Rest, Applied, Versions, Sql);
        {error, Reason} -> {error, {migration_read_failed, Version, Reason}}
    end.

-spec apply_loaded(pid(), migration(), [migration()], map(), [non_neg_integer()], binary()) ->
    {ok, [non_neg_integer()]} | {error, term()}.
apply_loaded(Connection, Migration, Rest, Applied, Versions, Sql) ->
    Version = maps:get(version, Migration),
    Checksum = crypto:hash(sha256, Sql),
    case maps:find(Version, Applied) of
        {ok, Checksum} -> apply_all(Connection, Rest, Applied, Versions);
        %% 已应用版本内容变化属于部署错误，必须中止而不是覆盖历史。
        {ok, _DifferentChecksum} -> {error, {migration_checksum_mismatch, Version}};
        error ->
            case apply_one(Connection, Migration, Sql, Checksum) of
                ok -> apply_all(Connection, Rest, Applied#{Version => Checksum}, [Version | Versions]);
                {error, Reason} -> {error, {migration_failed, Version, Reason}}
            end
    end.

-spec apply_one(pid(), migration(), binary(), binary()) -> ok | {error, term()}.
apply_one(Connection, Migration, Sql, Checksum) ->
    case mysql:query(Connection, Sql) of
        ok -> record_when_effect_valid(Connection, Migration, Checksum);
        {error, Reason} ->
            %% MySQL DDL 会在版本记录写入前独立提交。若上一次恰在此窗口退出，先验证
            %% schema 的真实效果；只有定义完全匹配才补记版本，不能把任意 duplicate 当成功。
            case migration_effect_present(Connection, maps:get(version, Migration)) of
                true -> record_applied(Connection, Migration, Checksum);
                false -> {error, safe_reason(Reason)}
            end
    end.

%% CREATE TABLE IF NOT EXISTS 成功只表示 SQL 可执行，不表示既存表满足权威 schema。
%% 对声明了完整 effect contract 的 migration，成功和 duplicate 恢复路径都必须先验证。
-spec record_when_effect_valid(pid(), migration(), binary()) -> ok | {error, term()}.
record_when_effect_valid(Connection, Migration = #{version := Version}, Checksum)
        when Version =:= 19; Version =:= 20; Version =:= 21; Version =:= 22;
            Version =:= 23; Version =:= 25; Version =:= 26; Version =:= 27;
            Version =:= 28 ->
    case migration_effect_present(Connection, Version) of
        true -> record_applied(Connection, Migration, Checksum);
        false -> {error, migration_effect_mismatch}
    end;
record_when_effect_valid(Connection, Migration, Checksum) ->
    record_applied(Connection, Migration, Checksum).

-spec record_applied(pid(), migration(), binary()) -> ok | {error, term()}.
record_applied(Connection, Migration, Checksum) ->
    case mysql:query(Connection,
            <<"INSERT INTO schema_migrations (version, name, checksum) VALUES (?, ?, ?)">>,
            [maps:get(version, Migration), maps:get(name, Migration), Checksum]) of
        ok -> ok;
        {error, Reason} -> {error, safe_reason(Reason)}
    end.

%% 已发布的非幂等 ALTER migration 必须逐项验证效果，避免部署中断后永久卡死。
-spec migration_effect_present(pid(), non_neg_integer()) -> boolean().
migration_effect_present(Connection, 5) ->
    column_matches(Connection, <<"processed_commands">>, <<"request_hash">>,
        <<"binary">>, 32, <<"YES">>, null);
migration_effect_present(Connection, 6) ->
    column_matches(Connection, <<"outbox_events">>, <<"correlation_id">>,
        <<"varchar">>, 64, <<"NO">>, <<"legacy">>) andalso
        index_matches(Connection, <<"outbox_events">>, <<"idx_outbox_correlation">>,
            <<"correlation_id">>);
migration_effect_present(Connection, 15) ->
    check_constraint_matches(Connection, <<"player_resources">>,
        <<"chk_player_resources_capacity">>);
migration_effect_present(Connection, 17) ->
    column_matches(Connection, <<"outbox_events">>, <<"max_attempts">>,
        <<"int">>, null, <<"NO">>, <<"10">>) andalso
        column_matches(Connection, <<"outbox_events">>, <<"claim_owner">>,
            <<"varchar">>, 255, <<"YES">>, null) andalso
        column_matches(Connection, <<"outbox_events">>, <<"claim_until">>,
            <<"datetime">>, null, <<"YES">>, null) andalso
        column_matches(Connection, <<"outbox_events">>, <<"failed_at">>,
            <<"datetime">>, null, <<"YES">>, null) andalso
        index_matches(Connection, <<"outbox_events">>, <<"idx_outbox_claim">>,
            <<"published_at,failed_at,next_attempt_at,claim_until,id">>);
migration_effect_present(Connection, 18) ->
    column_matches(Connection, <<"city_buildings">>, <<"task_id">>,
        <<"varchar">>, 64, <<"YES">>, null) andalso
        column_matches(Connection, <<"city_buildings">>, <<"completed_task_id">>,
            <<"varchar">>, 64, <<"YES">>, null) andalso
        index_matches(Connection, <<"city_buildings">>, <<"idx_city_buildings_finish">>,
            <<"state,finish_at,id">>) andalso
        check_constraint_matches(Connection, <<"city_buildings">>,
            <<"chk_city_buildings_state">>);
migration_effect_present(Connection, 19) ->
    Checks = [
        {columns, tiles_columns_match(Connection)},
        {primary_key, primary_key_matches(Connection, <<"tiles">>, <<"world_id,x,y">>)},
        {partition_index, index_matches(Connection, <<"tiles">>, <<"idx_tiles_partition">>,
            <<"world_id,partition_x,partition_y,y,x">>)},
        {world_foreign_key, foreign_key_matches(Connection, <<"tiles">>,
            <<"fk_tiles_world">>, <<"world_id">>, <<"worlds">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {terrain_check, check_constraint_matches(Connection, <<"tiles">>,
            <<"chk_tiles_terrain">>)},
        {movement_check, check_constraint_matches(Connection, <<"tiles">>,
            <<"chk_tiles_movement">>)},
        {version_check, check_constraint_matches(Connection, <<"tiles">>,
            <<"chk_tiles_version">>)}
    ],
    case [Name || {Name, false} <- Checks] of
        [] -> true;
        Failed ->
            logger:error(#{event => migration_effect_mismatch, version => 19,
                failed_contracts => Failed}),
            false
    end;
migration_effect_present(Connection, 20) ->
    Checks = [
        {columns, partition_lease_columns_match(Connection)},
        {primary_key, primary_key_matches(Connection, <<"partition_leases">>,
            <<"world_id,partition_x,partition_y">>)},
        {expiry_index, index_matches(Connection, <<"partition_leases">>,
            <<"idx_partition_leases_expiry">>,
            <<"lease_until,world_id,partition_x,partition_y">>)},
        {owner_index, index_matches(Connection, <<"partition_leases">>,
            <<"idx_partition_leases_owner">>, <<"owner_instance_id,lease_until">>)},
        {world_foreign_key, foreign_key_matches(Connection, <<"partition_leases">>,
            <<"fk_partition_leases_world">>, <<"world_id">>, <<"worlds">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {epoch_check, check_constraint_matches(Connection, <<"partition_leases">>,
            <<"chk_partition_leases_epoch">>)},
        {owner_check, check_constraint_matches(Connection, <<"partition_leases">>,
            <<"chk_partition_leases_owner">>)},
        {version_check, check_constraint_matches(Connection, <<"partition_leases">>,
            <<"chk_partition_leases_version">>)}
    ],
    case [Name || {Name, false} <- Checks] of
        [] -> true;
        Failed ->
            logger:error(#{event => migration_effect_mismatch, version => 20,
                failed_contracts => Failed}),
            false
    end;
migration_effect_present(Connection, 21) ->
    Checks = [
        {columns, world_building_columns_match(Connection)},
        {primary_key, primary_key_matches(Connection, <<"world_buildings">>, <<"id">>)},
        {position_unique, unique_index_matches(Connection, <<"world_buildings">>,
            <<"uk_world_buildings_position">>, <<"world_id,x,y">>)},
        {task_unique, unique_index_matches(Connection, <<"world_buildings">>,
            <<"uk_world_buildings_task">>, <<"task_id">>)},
        {completed_task_unique, unique_index_matches(Connection, <<"world_buildings">>,
            <<"uk_world_buildings_completed_task">>, <<"completed_task_id">>)},
        {player_queue_index, index_matches(Connection, <<"world_buildings">>,
            <<"idx_world_buildings_player_queue">>, <<"player_id,state,id">>)},
        {partition_index, index_matches(Connection, <<"world_buildings">>,
            <<"idx_world_buildings_partition">>,
            <<"world_id,partition_x,partition_y,y,x">>)},
        {world_foreign_key, foreign_key_matches(Connection, <<"world_buildings">>,
            <<"fk_world_buildings_world">>, <<"world_id">>, <<"worlds">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {player_foreign_key, foreign_key_matches(Connection, <<"world_buildings">>,
            <<"fk_world_buildings_player">>, <<"player_id">>, <<"players">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {type_check, check_constraint_matches(Connection, <<"world_buildings">>,
            <<"chk_world_buildings_type">>)},
        {state_check, check_constraint_matches(Connection, <<"world_buildings">>,
            <<"chk_world_buildings_state">>)},
        {epoch_check, check_constraint_matches(Connection, <<"world_buildings">>,
            <<"chk_world_buildings_owner_epoch">>)},
        {version_check, check_constraint_matches(Connection, <<"world_buildings">>,
            <<"chk_world_buildings_version">>)},
        {time_check, check_constraint_matches(Connection, <<"world_buildings">>,
            <<"chk_world_buildings_time">>)}
    ],
    case [Name || {Name, false} <- Checks] of
        [] -> true;
        Failed ->
            logger:error(#{event => migration_effect_mismatch, version => 21,
                failed_contracts => Failed}),
            false
    end;
migration_effect_present(Connection, 22) ->
    Checks = [
        {columns, table_columns_match(Connection, <<"marches">>, canonical_columns(22))},
        {primary_key, primary_key_matches(Connection, <<"marches">>, <<"id">>)},
        {command_unique, unique_index_matches(Connection, <<"marches">>,
            <<"uk_marches_command">>, <<"command_id">>)},
        {arrival_unique, unique_index_matches(Connection, <<"marches">>,
            <<"uk_marches_arrival_task">>, <<"arrival_task_id">>)},
        {confirm_unique, unique_index_matches(Connection, <<"marches">>,
            <<"uk_marches_source_confirm_task">>, <<"source_confirm_task_id">>)},
        {troop_state_index, index_matches(Connection, <<"marches">>,
            <<"idx_marches_troop_state">>, <<"troop_id,state,id">>)},
        {target_partition_index, index_matches(Connection, <<"marches">>,
            <<"idx_marches_target_partition">>,
            <<"world_id,target_partition_x,target_partition_y,state">>)},
        {player_foreign_key, foreign_key_matches(Connection, <<"marches">>,
            <<"fk_marches_player">>, <<"player_id">>, <<"players">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {state_check, check_constraint_matches(Connection, <<"marches">>,
            <<"chk_marches_state">>)},
        {troop_foreign_key, foreign_key_matches(Connection, <<"marches">>,
            <<"fk_marches_troop">>, <<"troop_id">>, <<"troops">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {world_foreign_key, foreign_key_matches(Connection, <<"marches">>,
            <<"fk_marches_world">>, <<"world_id">>, <<"worlds">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {time_check, check_constraint_matches(Connection, <<"marches">>,
            <<"chk_marches_time">>)},
        {source_epoch_check, check_constraint_matches(Connection, <<"marches">>,
            <<"chk_marches_source_epoch">>)},
        {version_check, check_constraint_matches(Connection, <<"marches">>,
            <<"chk_marches_version">>)}
    ],
    migration_checks(22, Checks);
migration_effect_present(Connection, 23) ->
    Checks = [
        {columns, table_columns_match(Connection, <<"troops">>, canonical_columns(23))},
        {primary_key, primary_key_matches(Connection, <<"troops">>, <<"id">>)},
        {player_no_unique, unique_index_matches(Connection, <<"troops">>,
            <<"uk_troops_player_no">>, <<"player_id,troop_no">>)},
        {partition_index, index_matches(Connection, <<"troops">>,
            <<"idx_troops_partition">>, <<"world_id,partition_x,partition_y,id">>)},
        {active_unique, unique_index_matches(Connection, <<"troops">>,
            <<"uk_troops_active_march">>, <<"active_march_id">>)},
        {player_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 23,
            <<"fk_troops_player">>, <<"player_id">>, <<"players">>, <<"id">>)},
        {city_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 23,
            <<"fk_troops_city">>, <<"city_id">>, <<"cities">>, <<"id">>)},
        {world_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 23,
            <<"fk_troops_world">>, <<"world_id">>, <<"worlds">>, <<"id">>)},
        {state_check, check_constraint_matches(Connection, <<"troops">>,
            <<"chk_troops_state">>)}
    ],
    migration_checks(23, Checks);
migration_effect_present(Connection, 25) ->
    Checks = [
        {columns, table_columns_match(Connection, <<"troops">>, canonical_columns(25))},
        {primary_key, primary_key_matches(Connection, <<"troops">>, <<"id">>)},
        {player_no_unique, unique_index_matches(Connection, <<"troops">>,
            <<"uk_troops_player_no">>, <<"player_id,troop_no">>)},
        {partition_index, index_matches(Connection, <<"troops">>,
            <<"idx_troops_partition">>, <<"world_id,partition_x,partition_y,id">>)},
        {active_unique, unique_index_matches(Connection, <<"troops">>,
            <<"uk_troops_active_march">>, <<"active_march_id">>)},
        {player_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 25,
            <<"fk_troops_player">>, <<"player_id">>, <<"players">>, <<"id">>)},
        {city_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 25,
            <<"fk_troops_city">>, <<"city_id">>, <<"cities">>, <<"id">>)},
        {world_foreign_key_absent, foreign_key_absent(Connection, <<"troops">>,
            <<"fk_troops_world">>)},
        {active_foreign_key_absent, foreign_key_absent(Connection, <<"troops">>,
            <<"fk_troops_active_march">>)},
        {state_check, check_constraint_matches(Connection, <<"troops">>,
            <<"chk_troops_state">>)}
    ],
    migration_checks(25, Checks);
migration_effect_present(Connection, 26) ->
    Checks = [
        {columns, table_columns_match(Connection, <<"troops">>, canonical_columns(26))},
        {primary_key, primary_key_matches(Connection, <<"troops">>, <<"id">>)},
        {player_no_unique, unique_index_matches(Connection, <<"troops">>,
            <<"uk_troops_player_no">>, <<"player_id,troop_no">>)},
        {partition_index, index_matches(Connection, <<"troops">>,
            <<"idx_troops_partition">>, <<"world_id,partition_x,partition_y,id">>)},
        {active_unique, unique_index_matches(Connection, <<"troops">>,
            <<"uk_troops_active_march">>, <<"active_march_id">>)},
        {player_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 26,
            <<"fk_troops_player">>, <<"player_id">>, <<"players">>, <<"id">>)},
        {city_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 26,
            <<"fk_troops_city">>, <<"city_id">>, <<"cities">>, <<"id">>)},
        {world_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 26,
            <<"fk_troops_world">>, <<"world_id">>, <<"worlds">>, <<"id">>)},
        {active_foreign_key, canonical_foreign_key_matches(Connection, <<"troops">>, 26,
            <<"fk_troops_active_march">>, <<"active_march_id">>, <<"marches">>, <<"id">>)},
        {state_check, check_constraint_matches(Connection, <<"troops">>,
            <<"chk_troops_state">>)}
    ],
    migration_checks(26, Checks);
migration_effect_present(Connection, 27) ->
    Checks = [
        {columns, table_columns_match(Connection, <<"outbox_events">>, canonical_columns(27))},
        {primary_key, primary_key_matches(Connection, <<"outbox_events">>, <<"id">>)},
        {event_unique, unique_index_matches(Connection, <<"outbox_events">>,
            <<"uk_outbox_event_id">>, <<"event_id">>)},
        {pending_index, index_matches(Connection, <<"outbox_events">>,
            <<"idx_outbox_pending">>, <<"published_at,next_attempt_at,id">>)},
        {aggregate_index, index_matches(Connection, <<"outbox_events">>,
            <<"idx_outbox_aggregate">>, <<"aggregate_type,aggregate_id,id">>)},
        {correlation_index, index_matches(Connection, <<"outbox_events">>,
            <<"idx_outbox_correlation">>, <<"correlation_id">>)},
        {claim_index, index_matches(Connection, <<"outbox_events">>,
            <<"idx_outbox_claim">>,
            <<"published_at,failed_at,next_attempt_at,claim_until,id">>)},
        {recipient_index, index_matches(Connection, <<"outbox_events">>,
            <<"idx_outbox_ws_recipient">>, <<"recipient_player_id,published_at,id">>)},
        {recipient_foreign_key, foreign_key_matches(Connection, <<"outbox_events">>,
            <<"fk_outbox_ws_recipient_player">>, <<"recipient_player_id">>,
            <<"players">>, <<"id">>, <<"RESTRICT">>, <<"RESTRICT">>)},
        {attempts_check, check_constraint_matches(Connection, <<"outbox_events">>,
            <<"chk_outbox_attempts">>)},
        {max_attempts_check, check_constraint_matches(Connection, <<"outbox_events">>,
            <<"chk_outbox_max_attempts">>)}
    ],
    migration_checks(27, Checks);
migration_effect_present(Connection, 28) ->
    Checks = [
        {columns, table_columns_match(Connection, <<"websocket_deliveries">>,
            canonical_columns(28))},
        {primary_key, primary_key_matches(Connection, <<"websocket_deliveries">>,
            <<"delivery_id">>)},
        {event_player_unique, unique_index_matches(Connection, <<"websocket_deliveries">>,
            <<"uk_websocket_deliveries_event_player">>, <<"event_id,player_id">>)},
        {claim_index, index_matches(Connection, <<"websocket_deliveries">>,
            <<"idx_websocket_deliveries_claim">>,
            <<"acked_at,failed_at,next_attempt_at,claim_until,delivery_id">>)},
        {player_index, index_matches(Connection, <<"websocket_deliveries">>,
            <<"idx_websocket_deliveries_player">>, <<"player_id,acked_at,delivery_id">>)},
        {player_foreign_key, foreign_key_matches(Connection, <<"websocket_deliveries">>,
            <<"fk_websocket_deliveries_player">>, <<"player_id">>, <<"players">>, <<"id">>,
            <<"RESTRICT">>, <<"RESTRICT">>)},
        {payload_version_check, check_constraint_matches(Connection,
            <<"websocket_deliveries">>, <<"chk_websocket_deliveries_payload_version">>)},
        {claim_pair_check, check_constraint_matches(Connection, <<"websocket_deliveries">>,
            <<"chk_websocket_deliveries_claim_pair">>)},
        {terminal_check, check_constraint_matches(Connection, <<"websocket_deliveries">>,
            <<"chk_websocket_deliveries_terminal">>)}
    ],
    migration_checks(28, Checks);
migration_effect_present(_Connection, _Version) -> false.

-spec migration_checks(non_neg_integer(), [{atom(), boolean()}]) -> boolean().
migration_checks(Version, Checks) ->
    case [Name || {Name, false} <- Checks] of
        [] -> true;
        Failed -> logger:error(#{event => migration_effect_mismatch, version => Version,
            failed_contracts => Failed}), false
    end.

%% 022/023/025/026/027/028 的 effect contract 比“列存在”更严格：顺序、unsigned、nullable、默认值与
%% generated 属性共同决定运行时 SQL 和中断补账本是否安全。
-spec canonical_columns(22 | 23 | 25 | 26 | 27 | 28) -> [[term()]].
canonical_columns(22) -> [
    [<<"id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"command_id">>, <<"varchar(64)">>, <<"NO">>, null, <<>>],
    [<<"correlation_id">>, <<"varchar(64)">>, <<"NO">>, null, <<>>],
    [<<"player_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"troop_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"world_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"source_x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"source_y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"target_x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"target_y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"source_partition_x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"source_partition_y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"target_partition_x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"target_partition_y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"path">>, <<"json">>, <<"NO">>, null, <<>>],
    [<<"path_cost">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"searched_nodes">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"config_version">>, <<"varchar(64)">>, <<"NO">>, null, <<>>],
    [<<"state">>, <<"varchar(32)">>, <<"NO">>, null, <<>>],
    [<<"arrival_task_id">>, <<"varchar(64)">>, <<"NO">>, null, <<>>],
    [<<"source_confirm_task_id">>, <<"varchar(64)">>, <<"YES">>, null, <<>>],
    [<<"source_owner_epoch">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"target_owner_epoch">>, <<"bigint unsigned">>, <<"YES">>, null, <<>>],
    [<<"started_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
    [<<"arrive_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
    [<<"arrived_at">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"completed_at">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"version">>, <<"bigint unsigned">>, <<"NO">>, <<"1">>, <<>>],
    [<<"created_at">>, <<"datetime(6)">>, <<"NO">>, <<"current_timestamp(6)">>,
        <<"default_generated">>],
    [<<"updated_at">>, <<"datetime(6)">>, <<"NO">>, <<"current_timestamp(6)">>,
        <<"default_generated on update current_timestamp(6)">>]
];
canonical_columns(23) -> troop_columns(<<"YES">>);
canonical_columns(25) -> troop_columns(<<"YES">>);
canonical_columns(26) -> troop_columns(<<"NO">>);
canonical_columns(27) -> [
    [<<"id">>, <<"bigint unsigned">>, <<"NO">>, null, <<"auto_increment">>],
    [<<"event_id">>, <<"varchar(36)">>, <<"NO">>, null, <<>>],
    [<<"aggregate_type">>, <<"varchar(128)">>, <<"NO">>, null, <<>>],
    [<<"aggregate_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"recipient_player_id">>, <<"bigint unsigned">>, <<"YES">>, null, <<>>],
    [<<"event_type">>, <<"varchar(128)">>, <<"NO">>, null, <<>>],
    [<<"correlation_id">>, <<"varchar(64)">>, <<"NO">>, <<"legacy">>, <<>>],
    [<<"payload">>, <<"json">>, <<"NO">>, null, <<>>],
    [<<"payload_version">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"occurred_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
    [<<"published_at">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"attempts">>, <<"int unsigned">>, <<"NO">>, <<"0">>, <<>>],
    [<<"max_attempts">>, <<"int unsigned">>, <<"NO">>, <<"10">>, <<>>],
    [<<"claim_owner">>, <<"varchar(255)">>, <<"YES">>, null, <<>>],
    [<<"claim_until">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"failed_at">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"next_attempt_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
    [<<"last_error">>, <<"varchar(512)">>, <<"YES">>, null, <<>>]
];
canonical_columns(28) -> [
    [<<"delivery_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<"auto_increment">>],
    [<<"event_id">>, <<"varchar(36)">>, <<"NO">>, null, <<>>],
    [<<"player_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"event_type">>, <<"varchar(128)">>, <<"NO">>, null, <<>>],
    [<<"correlation_id">>, <<"varchar(64)">>, <<"NO">>, null, <<>>],
    [<<"payload">>, <<"json">>, <<"NO">>, null, <<>>],
    [<<"payload_version">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
    [<<"occurred_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
    [<<"attempts">>, <<"int unsigned">>, <<"NO">>, <<"0">>, <<>>],
    [<<"next_attempt_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
    [<<"claim_owner">>, <<"varchar(255)">>, <<"YES">>, null, <<>>],
    [<<"claim_until">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"acked_at">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"failed_at">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
    [<<"last_error">>, <<"varchar(512)">>, <<"YES">>, null, <<>>],
    [<<"created_at">>, <<"datetime(6)">>, <<"NO">>, <<"current_timestamp(6)">>,
        <<"default_generated">>],
    [<<"updated_at">>, <<"datetime(6)">>, <<"NO">>, <<"current_timestamp(6)">>,
        <<"default_generated on update current_timestamp(6)">>]
].

-spec troop_columns(binary()) -> [[term()]].
troop_columns(PositionNullable) -> [
    [<<"id">>, <<"bigint unsigned">>, <<"NO">>, null, <<"auto_increment">>],
    [<<"player_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"city_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"world_id">>, <<"bigint unsigned">>, PositionNullable, null, <<>>],
    [<<"x">>, <<"int unsigned">>, PositionNullable, null, <<>>],
    [<<"y">>, <<"int unsigned">>, PositionNullable, null, <<>>],
    [<<"partition_x">>, <<"int unsigned">>, PositionNullable, null, <<>>],
    [<<"partition_y">>, <<"int unsigned">>, PositionNullable, null, <<>>],
    [<<"active_march_id">>, <<"bigint unsigned">>, <<"YES">>, null, <<>>],
    [<<"troop_no">>, <<"smallint unsigned">>, <<"NO">>, <<"1">>, <<>>],
    [<<"state">>, <<"varchar(16)">>, <<"NO">>, <<"idle">>, <<>>],
    [<<"unit_count">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
    [<<"version">>, <<"bigint unsigned">>, <<"NO">>, <<"1">>, <<>>],
    [<<"created_at">>, <<"datetime(6)">>, <<"NO">>, <<"current_timestamp(6)">>,
        <<"default_generated">>],
    [<<"updated_at">>, <<"datetime(6)">>, <<"NO">>, <<"current_timestamp(6)">>,
        <<"default_generated on update current_timestamp(6)">>]
].

-spec table_columns_match(pid(), binary(), [[term()]]) -> boolean().
table_columns_match(Connection, Table, Expected) ->
    Sql = <<"SELECT column_name, LOWER(column_type), is_nullable, column_default, LOWER(extra) "
        "FROM information_schema.columns WHERE table_schema = DATABASE() "
        "AND table_name = ? ORDER BY ordinal_position">>,
    case mysql:query(Connection, Sql, [Table]) of
        {ok, _Columns, Rows} -> normalize_column_rows(Rows) =:= Expected;
        _ -> false
    end.

-spec world_building_columns_match(pid()) -> boolean().
world_building_columns_match(Connection) ->
    Sql = <<"SELECT column_name, LOWER(column_type), is_nullable, column_default, LOWER(extra) "
        "FROM information_schema.columns WHERE table_schema = DATABASE() "
        "AND table_name = 'world_buildings' ORDER BY ordinal_position">>,
    case mysql:query(Connection, Sql) of
        {ok, _Columns, Rows} ->
            normalize_column_rows(Rows) =:= [
                [<<"id">>, <<"bigint unsigned">>, <<"NO">>, null, <<"auto_increment">>],
                [<<"world_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
                [<<"player_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
                [<<"x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"partition_x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"partition_y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"building_type">>, <<"varchar(16)">>, <<"NO">>, null, <<>>],
                [<<"state">>, <<"varchar(16)">>, <<"NO">>, null, <<>>],
                [<<"task_id">>, <<"varchar(64)">>, <<"NO">>, null, <<>>],
                [<<"completed_task_id">>, <<"varchar(64)">>, <<"YES">>, null, <<>>],
                [<<"owner_epoch">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
                [<<"started_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
                [<<"finish_at">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
                [<<"completed_at">>, <<"datetime(6)">>, <<"YES">>, null, <<>>],
                [<<"version">>, <<"bigint unsigned">>, <<"NO">>, <<"1">>, <<>>],
                [<<"created_at">>, <<"datetime(6)">>, <<"NO">>,
                    <<"current_timestamp(6)">>, <<"default_generated">>],
                [<<"updated_at">>, <<"datetime(6)">>, <<"NO">>,
                    <<"current_timestamp(6)">>,
                    <<"default_generated on update current_timestamp(6)">>]
            ];
        _ -> false
    end.

-spec partition_lease_columns_match(pid()) -> boolean().
partition_lease_columns_match(Connection) ->
    Sql = <<"SELECT column_name, LOWER(column_type), is_nullable, column_default, LOWER(extra) "
        "FROM information_schema.columns WHERE table_schema = DATABASE() "
        "AND table_name = 'partition_leases' ORDER BY ordinal_position">>,
    case mysql:query(Connection, Sql) of
        {ok, _Columns, Rows} ->
            normalize_column_rows(Rows) =:= [
                [<<"world_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
                [<<"partition_x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"partition_y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"owner_instance_id">>, <<"varbinary(128)">>, <<"NO">>, null, <<>>],
                [<<"epoch">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
                [<<"lease_until">>, <<"datetime(6)">>, <<"NO">>, null, <<>>],
                [<<"version">>, <<"bigint unsigned">>, <<"NO">>, <<"1">>, <<>>],
                [<<"created_at">>, <<"datetime(6)">>, <<"NO">>,
                    <<"current_timestamp(6)">>, <<"default_generated">>],
                [<<"updated_at">>, <<"datetime(6)">>, <<"NO">>,
                    <<"current_timestamp(6)">>,
                    <<"default_generated on update current_timestamp(6)">>]
            ];
        _ -> false
    end.

-spec tiles_columns_match(pid()) -> boolean().
tiles_columns_match(Connection) ->
    Sql = <<"SELECT column_name, LOWER(column_type), is_nullable, column_default, LOWER(extra) "
        "FROM information_schema.columns WHERE table_schema = DATABASE() "
        "AND table_name = 'tiles' ORDER BY ordinal_position">>,
    case mysql:query(Connection, Sql) of
        {ok, _Columns, Rows} ->
            normalize_column_rows(Rows) =:= [
                [<<"world_id">>, <<"bigint unsigned">>, <<"NO">>, null, <<>>],
                [<<"x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"partition_x">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"partition_y">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"terrain_type">>, <<"varchar(16)">>, <<"NO">>, null, <<>>],
                [<<"passable">>, <<"tinyint(1)">>, <<"NO">>, null, <<>>],
                [<<"move_cost">>, <<"int unsigned">>, <<"NO">>, null, <<>>],
                [<<"version">>, <<"bigint unsigned">>, <<"NO">>, <<"1">>, <<>>],
                [<<"created_at">>, <<"datetime(6)">>, <<"NO">>,
                    <<"current_timestamp(6)">>, <<"default_generated">>],
                [<<"updated_at">>, <<"datetime(6)">>, <<"NO">>,
                    <<"current_timestamp(6)">>,
                    <<"default_generated on update current_timestamp(6)">>]
            ];
        _ -> false
    end.

-spec normalize_column_rows([[term()]]) -> [[term()]].
normalize_column_rows(Rows) ->
    [[to_binary(Name), to_binary(Type), to_binary(Nullable),
        normalize_default_lower(Default), to_binary(Extra)]
        || [Name, Type, Nullable, Default, Extra] <- Rows].

-spec normalize_default_lower(term()) -> term().
normalize_default_lower(null) -> null;
normalize_default_lower(undefined) -> null;
normalize_default_lower(Value) -> string:lowercase(to_binary(Value)).

-spec primary_key_matches(pid(), binary(), binary()) -> boolean().
primary_key_matches(Connection, Table, ExpectedColumns) ->
    Sql = <<"SELECT non_unique, GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') "
        "FROM information_schema.statistics WHERE table_schema = DATABASE() "
        "AND table_name = ? AND index_name = 'PRIMARY' GROUP BY non_unique">>,
    case mysql:query(Connection, Sql, [Table]) of
        {ok, _Columns, [[0, Columns0]]} -> to_binary(Columns0) =:= ExpectedColumns;
        _ -> false
    end.

-spec canonical_foreign_key_matches(pid(), binary(), 23 | 25 | 26, binary(), binary(),
    binary(), binary()) -> boolean().
canonical_foreign_key_matches(Connection, Table, Version, Constraint, Columns,
        ReferencedTable, ReferencedColumns) ->
    {DeleteRule, UpdateRule} = canonical_foreign_key_rules(Version, Constraint),
    foreign_key_matches(Connection, Table, Constraint, Columns, ReferencedTable,
        ReferencedColumns, DeleteRule, UpdateRule).

%% 013 中两个旧 FK 没有显式动作；MySQL information_schema 对省略动作报告
%% NO ACTION。023/026 新增的 FK 显式声明 RESTRICT，不能把两种 canonical 元数据混同。
-spec canonical_foreign_key_rules(23 | 25 | 26, binary()) -> {binary(), binary()}.
canonical_foreign_key_rules(Version, Constraint)
        when (Version =:= 23 orelse Version =:= 25 orelse Version =:= 26) andalso
            (Constraint =:= <<"fk_troops_player">> orelse
                Constraint =:= <<"fk_troops_city">>) ->
    {<<"NO ACTION">>, <<"NO ACTION">>};
canonical_foreign_key_rules(Version, <<"fk_troops_world">>)
        when Version =:= 23 orelse Version =:= 26 ->
    {<<"RESTRICT">>, <<"RESTRICT">>};
canonical_foreign_key_rules(26, <<"fk_troops_active_march">>) ->
    {<<"RESTRICT">>, <<"RESTRICT">>}.

-spec foreign_key_absent(pid(), binary(), binary()) -> boolean().
foreign_key_absent(Connection, Table, Constraint) ->
    Sql = <<"SELECT COUNT(*) FROM information_schema.key_column_usage "
        "WHERE constraint_schema = DATABASE() AND table_name = ? "
        "AND constraint_name = ? AND referenced_table_name IS NOT NULL">>,
    case mysql:query(Connection, Sql, [Table, Constraint]) of
        {ok, _Columns, [[0]]} -> true;
        _ -> false
    end.

-spec foreign_key_matches(pid(), binary(), binary(), binary(), binary(), binary(),
    binary(), binary()) -> boolean().
foreign_key_matches(Connection, Table, Constraint, Columns, ReferencedTable,
        ReferencedColumns, DeleteRule, UpdateRule) ->
    Sql = <<"SELECT GROUP_CONCAT(column_name ORDER BY ordinal_position SEPARATOR ','), "
        "kcu.referenced_table_name, "
        "GROUP_CONCAT(referenced_column_name ORDER BY ordinal_position SEPARATOR ','), "
        "rc.delete_rule, rc.update_rule "
        "FROM information_schema.key_column_usage kcu "
        "JOIN information_schema.referential_constraints rc "
        "ON rc.constraint_schema = kcu.constraint_schema "
        "AND rc.table_name = kcu.table_name AND rc.constraint_name = kcu.constraint_name "
        "WHERE kcu.table_schema = DATABASE() AND kcu.table_name = ? "
        "AND kcu.constraint_name = ? AND kcu.referenced_table_name IS NOT NULL "
        "GROUP BY kcu.referenced_table_name, rc.delete_rule, rc.update_rule">>,
    case mysql:query(Connection, Sql, [Table, Constraint]) of
        {ok, _ResultColumns,
                [[Columns0, ReferencedTable0, ReferencedColumns0, DeleteRule0, UpdateRule0]]} ->
            to_binary(Columns0) =:= Columns andalso
                to_binary(ReferencedTable0) =:= ReferencedTable andalso
                to_binary(ReferencedColumns0) =:= ReferencedColumns andalso
                to_binary(DeleteRule0) =:= DeleteRule andalso
                to_binary(UpdateRule0) =:= UpdateRule;
        _ -> false
    end.

-spec column_matches(pid(), binary(), binary(), binary(), term(), binary(), term()) -> boolean().
column_matches(Connection, Table, Column, DataType, Length, Nullable, Default) ->
    Sql = <<"SELECT LOWER(data_type), character_maximum_length, is_nullable, column_default "
        "FROM information_schema.columns WHERE table_schema = DATABASE() "
        "AND table_name = ? AND column_name = ?">>,
    case mysql:query(Connection, Sql, [Table, Column]) of
        {ok, _Columns, [[DataType0, Length, Nullable0, Default0]]} ->
            to_binary(DataType0) =:= DataType andalso
                to_binary(Nullable0) =:= Nullable andalso
                normalize_default(Default0) =:= Default;
        _ -> false
    end.

-spec index_matches(pid(), binary(), binary(), binary()) -> boolean().
index_matches(Connection, Table, Index, ExpectedColumns) ->
    Sql = <<"SELECT non_unique, GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') "
        "FROM information_schema.statistics WHERE table_schema = DATABASE() "
        "AND table_name = ? AND index_name = ? GROUP BY non_unique">>,
    case mysql:query(Connection, Sql, [Table, Index]) of
        {ok, _Columns, [[1, Columns0]]} -> to_binary(Columns0) =:= ExpectedColumns;
        _ -> false
    end.

-spec unique_index_matches(pid(), binary(), binary(), binary()) -> boolean().
unique_index_matches(Connection, Table, Index, ExpectedColumns) ->
    Sql = <<"SELECT non_unique, GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') "
        "FROM information_schema.statistics WHERE table_schema = DATABASE() "
        "AND table_name = ? AND index_name = ? GROUP BY non_unique">>,
    case mysql:query(Connection, Sql, [Table, Index]) of
        {ok, _Columns, [[0, Columns0]]} -> to_binary(Columns0) =:= ExpectedColumns;
        _ -> false
    end.

-spec check_constraint_matches(pid(), binary(), binary()) -> boolean().
check_constraint_matches(Connection, Table, Constraint) ->
    Sql = <<"SELECT cc.check_clause FROM information_schema.check_constraints cc "
        "JOIN information_schema.table_constraints tc "
        "ON tc.constraint_schema = cc.constraint_schema "
        "AND tc.constraint_name = cc.constraint_name "
        "WHERE cc.constraint_schema = DATABASE() AND cc.constraint_name = ? "
        "AND tc.table_name = ? AND tc.constraint_type = 'CHECK'">>,
    case mysql:query(Connection, Sql, [Constraint, Table]) of
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_player_resources_capacity">> ->
            Clause = string:lowercase(to_binary(Clause0)),
            Normalized = binary:replace(binary:replace(binary:replace(binary:replace(
                Clause, <<"`">>, <<>>, [global]), <<" ">>, <<>>, [global]),
                <<"(">>, <<>>, [global]), <<")">>, <<>>, [global]),
            Normalized =:= <<"amount<=capacity">>;
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_city_buildings_state">> ->
            Clause = string:lowercase(to_binary(Clause0)),
            binary:match(Clause, <<"state">>) =/= nomatch andalso
                binary:match(Clause, <<"idle">>) =/= nomatch andalso
                binary:match(Clause, <<"upgrading">>) =/= nomatch;
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_tiles_terrain">> ->
            check_clause_semantically_equal(Clause0,
                <<"terrain_type IN ('plain', 'forest', 'mountain', 'water')">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_tiles_movement">> ->
            check_clause_semantically_equal(Clause0,
                <<"(passable = TRUE AND move_cost > 0) OR "
                    "(passable = FALSE AND move_cost = 0)">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_tiles_version">> ->
            check_clause_semantically_equal(Clause0, <<"version > 0">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_partition_leases_epoch">> ->
            check_clause_semantically_equal(Clause0, <<"epoch > 0">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_partition_leases_owner">> ->
            check_clause_semantically_equal(Clause0,
                %% MySQL 8.4 将 OCTET_LENGTH canonicalize 为同义的 LENGTH。
                <<"LENGTH(owner_instance_id) BETWEEN 1 AND 128">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_partition_leases_version">> ->
            check_clause_semantically_equal(Clause0, <<"version > 0">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_world_buildings_type">> ->
            check_clause_semantically_equal(Clause0, <<"building_type = 'fort'">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_world_buildings_state">> ->
            check_clause_semantically_equal(Clause0,
                <<"state IN ('constructing', 'completed')">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_world_buildings_owner_epoch">> ->
            check_clause_semantically_equal(Clause0, <<"owner_epoch > 0">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_world_buildings_version">> ->
            check_clause_semantically_equal(Clause0, <<"version > 0">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_world_buildings_time">> ->
            check_clause_semantically_equal(Clause0, <<"finish_at >= started_at">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_marches_state">> ->
            check_clause_semantically_equal(Clause0,
                <<"state IN ('marching', 'awaiting_source_confirm', 'completed')">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_marches_time">> ->
            check_clause_semantically_equal(Clause0, <<"arrive_at >= started_at">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_marches_source_epoch">> ->
            check_clause_semantically_equal(Clause0, <<"source_owner_epoch > 0">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_marches_version">> ->
            check_clause_semantically_equal(Clause0, <<"version > 0">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_troops_state">> ->
            check_clause_semantically_equal(Clause0, <<"state IN ('idle', 'marching')">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_outbox_attempts">> ->
            check_clause_semantically_equal(Clause0, <<"attempts <= max_attempts">>);
        {ok, _Columns, [[Clause0]]} when Constraint =:= <<"chk_outbox_max_attempts">> ->
            check_clause_semantically_equal(Clause0, <<"max_attempts BETWEEN 1 AND 10">>);
        {ok, _Columns, [[Clause0]]}
                when Constraint =:= <<"chk_websocket_deliveries_payload_version">> ->
            check_clause_semantically_equal(Clause0, <<"payload_version > 0">>);
        {ok, _Columns, [[Clause0]]}
                when Constraint =:= <<"chk_websocket_deliveries_claim_pair">> ->
            check_clause_semantically_equal(Clause0,
                <<"(claim_owner IS NULL) = (claim_until IS NULL)">>);
        {ok, _Columns, [[Clause0]]}
                when Constraint =:= <<"chk_websocket_deliveries_terminal">> ->
            check_clause_semantically_equal(Clause0,
                <<"acked_at IS NULL OR failed_at IS NULL">>);
        _ -> false
    end.

%% MySQL 会补反引号、字符集 introducer 及原子谓词括号。这里只消除这些不影响
%% 语义的 canonical 差异，保留 AND/OR 的分组并做完整等值比较；额外分支、相反
%% 比较或扩大的 IN 集合都会被拒绝，不能再靠包含若干 token 冒充发布约束。
-spec check_clause_semantically_equal(term(), binary()) -> boolean().
check_clause_semantically_equal(Actual, Expected) ->
    canonical_check_clause(Actual) =:= canonical_check_clause(Expected).

-spec canonical_check_clause(term()) -> binary().
canonical_check_clause(Clause0) ->
    Lower = string:lowercase(to_binary(Clause0)),
    Unescaped = binary:replace(Lower, <<"\\'">>, <<"'">>, [global]),
    WithoutIntroducers = re:replace(Unescaped, <<"_[a-z0-9]+'">>, <<"'">>,
        [global, {return, binary}]),
    Compact = re:replace(WithoutIntroducers, <<"[`\\s]">>, <<>>,
        [global, {return, binary}]),
    Booleans = binary:replace(binary:replace(Compact,
        <<"=true">>, <<"=1">>, [global]), <<"=false">>, <<"=0">>, [global]),
    %% information_schema 通常把每个比较再包一层括号；去掉原子层括号不会改变
    %% 运算优先级，而逻辑子表达式的括号必须保留。
    Atomic = re:replace(Booleans,
        <<"\\(([a-z_][a-z0-9_]*(?:=|<>|!=|<=|>=|<|>)(?:[a-z_][a-z0-9_]*|[0-9]+))\\)">>,
        <<"\\1">>, [global, {return, binary}]),
    %% MySQL 也会给 IS NULL 原子谓词增加括号；只移除原子层括号，保留 OR/AND 分组。
    NullAtomic = re:replace(Atomic,
        <<"\\(([a-z_][a-z0-9_]*(?:isnull|isnotnull))\\)">>, <<"\\1">>,
        [global, {return, binary}]),
    strip_outer_parentheses(NullAtomic).

-spec strip_outer_parentheses(binary()) -> binary().
strip_outer_parentheses(<<"(", Rest/binary>>) when byte_size(Rest) > 0 ->
    case binary:last(Rest) =:= $) andalso encloses_whole_expression(Rest) of
        true ->
            strip_outer_parentheses(binary:part(Rest, 0, byte_size(Rest) - 1));
        false -> <<"(", Rest/binary>>
    end;
strip_outer_parentheses(Clause) -> Clause.

-spec encloses_whole_expression(binary()) -> boolean().
encloses_whole_expression(Rest) ->
    encloses_whole_expression(Rest, 1, 0, byte_size(Rest)).

-spec encloses_whole_expression(binary(), integer(), non_neg_integer(), non_neg_integer()) ->
    boolean().
encloses_whole_expression(_Rest, _Depth, Position, Size) when Position >= Size -> true;
encloses_whole_expression(Rest, Depth, Position, Size) ->
    Character = binary:at(Rest, Position),
    NextDepth = case Character of
        $( -> Depth + 1;
        $) -> Depth - 1;
        _ -> Depth
    end,
    case NextDepth =:= 0 andalso Position < Size - 1 of
        true -> false;
        false -> encloses_whole_expression(Rest, NextDepth, Position + 1, Size)
    end.

-spec normalize_default(term()) -> term().
normalize_default(null) -> null;
normalize_default(undefined) -> null;
normalize_default(Value) -> to_binary(Value).

-spec schema_status(pid()) -> ready | missing | pending | incompatible |
    checksum_mismatch | unavailable.
schema_status(Connection) ->
    case migration_table_exists(Connection) of
        false -> missing;
        true ->
            case {expected_migrations(), applied(Connection)} of
                {{ok, Expected}, {ok, Applied}} -> schema_state(Expected, Applied);
                _ -> unavailable
            end
    end.

-spec migration_table_exists(pid()) -> boolean().
migration_table_exists(Connection) ->
    Sql = <<"SELECT COUNT(*) FROM information_schema.tables "
        "WHERE table_schema = DATABASE() AND table_name = 'schema_migrations'">>,
    case mysql:query(Connection, Sql) of
        {ok, _Columns, [[1]]} -> true;
        _ -> false
    end.

-spec expected_migrations() -> {ok, #{non_neg_integer() => binary()}} | {error, term()}.
expected_migrations() ->
    case migration_directory() of
        {error, Reason} -> {error, Reason};
        {ok, Directory} ->
            case migrations(Directory) of
                {ok, Migrations} -> expected_checksums(Migrations, #{});
                {error, Reason} -> {error, Reason}
            end
    end.

-spec expected_checksums([migration()], map()) -> {ok, map()} | {error, term()}.
expected_checksums([], Acc) -> {ok, Acc};
expected_checksums([Migration | Rest], Acc) ->
    case file:read_file(maps:get(path, Migration)) of
        {ok, Sql} -> expected_checksums(Rest, Acc#{maps:get(version, Migration) =>
            crypto:hash(sha256, Sql)});
        {error, Reason} -> {error, Reason}
    end.

-spec parse_path(file:filename_all()) -> migration().
parse_path(Path) ->
    Base = filename:basename(Path, ".sql"),
    case string:split(Base, "_", leading) of
        [VersionString, Name] when Name =/= [] ->
            case list_to_integer(VersionString) of
                Version when Version > 0 ->
                    #{version => Version, name => list_to_binary(Name), path => Path};
                _ -> error({invalid_migration_filename, Base})
            end;
        _ -> error({invalid_migration_filename, Base})
    end.

-spec compare_migrations(migration(), migration()) -> boolean().
compare_migrations(Left, Right) -> maps:get(version, Left) < maps:get(version, Right).

-spec safe_reason(term()) -> term().
safe_reason({Code, _State, _Message}) when is_integer(Code) -> {mysql_error, Code};
safe_reason(_Reason) -> query_failed.

-spec to_binary(binary() | list()) -> binary().
to_binary(Value) when is_binary(Value) -> Value;
to_binary(Value) when is_list(Value) -> unicode:characters_to_binary(Value).

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => unavailable, backend => mysql, retryable => true}}.
