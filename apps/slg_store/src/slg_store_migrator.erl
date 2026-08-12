-module(slg_store_migrator).

%% @doc 串行执行只前向演进的 SQL migration。
%% MySQL advisory lock 防止多个运维实例并发迁移，checksum 防止已发布脚本被静默改写。

-export([run/0, migrations/1, schema_status/0, schema_state/2]).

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
        ok -> record_applied(Connection, Migration, Checksum);
        {error, Reason} ->
            %% MySQL DDL 会在版本记录写入前独立提交。若上一次恰在此窗口退出，先验证
            %% schema 的真实效果；只有定义完全匹配才补记版本，不能把任意 duplicate 当成功。
            case migration_effect_present(Connection, maps:get(version, Migration)) of
                true -> record_applied(Connection, Migration, Checksum);
                false -> {error, safe_reason(Reason)}
            end
    end.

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
migration_effect_present(_Connection, _Version) -> false.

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
        _ -> false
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
