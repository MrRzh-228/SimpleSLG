-module(slg_store_migrator).

%% @doc 串行执行只前向演进的 SQL migration。
%% MySQL advisory lock 防止多个运维实例并发迁移，checksum 防止已发布脚本被静默改写。

-export([run/0, migrations/1]).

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
    case code:priv_dir(slg_store) of
        {error, Reason} -> {error, {priv_dir_unavailable, Reason}};
        PrivDirectory ->
            Directory = filename:join(PrivDirectory, "migrations"),
            case migrations(Directory) of
                {ok, Migrations} ->
                    case applied(Connection) of
                        {ok, Applied} -> apply_all(Connection, Migrations, Applied, []);
                        {error, Reason} -> {error, {migration_state_failed, Reason}}
                    end;
                {error, Reason} -> {error, Reason}
            end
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
        ok ->
            case mysql:query(Connection,
                    <<"INSERT INTO schema_migrations (version, name, checksum) VALUES (?, ?, ?)">>,
                    [maps:get(version, Migration), maps:get(name, Migration), Checksum]) of
                ok -> ok;
                {error, Reason} -> {error, safe_reason(Reason)}
            end;
        {error, Reason} -> {error, safe_reason(Reason)}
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

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => unavailable, backend => mysql, retryable => true}}.
