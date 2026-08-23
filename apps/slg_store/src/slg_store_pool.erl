-module(slg_store_pool).
-behaviour(gen_server).

%% @doc 数据存储的有界准入控制器。
%% 每个底层连接同一时刻只发放一个 lease，容量耗尽立即返回 busy，避免请求堆积到驱动 mailbox。

-export([start_link/0, checkout_mysql/0, checkout_mysql/1, checkout_redis/0,
    connection/1, release/1, release/2, health/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-opaque lease() :: {slg_store_lease, mysql | redis, pid(), reference()}.
-type lease_info() :: #{
    backend := mysql | redis,
    connection := pid(),
    owner := pid(),
    monitor := reference()
}.
-type state() :: #{
    leases := #{reference() => lease_info()},
    occupied := #{{mysql | redis, pid()} => reference()}
}.

-export_type([lease/0]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec checkout_mysql() -> {ok, lease()} | {error, unavailable | busy}.
checkout_mysql() -> checkout(mysql).

-spec checkout_mysql(pos_integer()) -> {ok, lease()} | {error, unavailable | busy}.
checkout_mysql(TimeoutMs) when is_integer(TimeoutMs), TimeoutMs > 0 ->
    checkout(mysql, TimeoutMs).

-spec checkout_redis() -> {ok, lease()} | {error, unavailable | busy}.
checkout_redis() -> checkout(redis).

-spec connection(lease()) -> pid().
connection({slg_store_lease, _Backend, Connection, _LeaseRef}) -> Connection.

-spec release(lease()) -> ok.
release({slg_store_lease, _Backend, _Connection, LeaseRef}) ->
    safe_call({release, LeaseRef}, ok).

-spec release(lease(), pos_integer()) -> ok.
release({slg_store_lease, _Backend, _Connection, LeaseRef}, TimeoutMs)
        when is_integer(TimeoutMs), TimeoutMs > 0 ->
    safe_call({release, LeaseRef}, ok, TimeoutMs).

-spec health() -> map().
health() ->
    case slg_store_config:enabled() of
        false -> #{enabled => false, mysql_connections => 0, redis_connections => 0};
        true -> safe_call(health, unavailable_health())
    end.

-spec init([]) -> {ok, state()}.
init([]) -> {ok, #{leases => #{}, occupied => #{}}}.

-spec handle_call(term(), gen_server:from(), state()) -> {reply, term(), state()}.
handle_call({checkout, Backend}, {Owner, _Tag}, State) when Backend =:= mysql; Backend =:= redis ->
    checkout_connection(Backend, Owner, State);
handle_call({release, LeaseRef}, {Owner, _Tag}, State) ->
    %% 只有 lease owner 可以主动释放，防止其他进程误释放仍在执行的连接。
    case maps:find(LeaseRef, maps:get(leases, State)) of
        {ok, #{owner := Owner}} -> {reply, ok, remove_lease(LeaseRef, State)};
        _ -> {reply, ok, State}
    end;
handle_call(health, _From, State) ->
    Mysql = safe_connections(mysql),
    Redis = safe_connections(redis),
    {reply, #{
        enabled => true,
        mysql_connections => length(Mysql),
        redis_connections => length(Redis),
        mysql_in_flight => in_flight(mysql, State),
        redis_in_flight => in_flight(redis, State)
    }, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), state()) -> {noreply, state()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), state()) -> {noreply, state()}.
handle_info({'DOWN', MonitorRef, process, _Owner, _Reason}, State) ->
    %% owner 异常退出时自动回收 lease，防止连接永久占用。
    case lease_by_monitor(MonitorRef, maps:get(leases, State)) of
        {ok, LeaseRef} -> {noreply, remove_lease(LeaseRef, State)};
        error -> {noreply, State}
    end;
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), state()) -> ok.
terminate(_Reason, State) ->
    maps:foreach(
        fun(_LeaseRef, #{monitor := MonitorRef}) ->
            _ = erlang:demonitor(MonitorRef, [flush])
        end,
        maps:get(leases, State)
    ),
    ok.

-spec checkout(mysql | redis) -> {ok, lease()} | {error, unavailable | busy}.
checkout(Backend) -> safe_call({checkout, Backend}, {error, unavailable}).

-spec checkout(mysql | redis, pos_integer()) -> {ok, lease()} | {error, unavailable | busy}.
checkout(Backend, TimeoutMs) ->
    safe_call({checkout, Backend}, {error, unavailable}, TimeoutMs).

-spec safe_call(term(), term()) -> term().
safe_call(Request, Default) ->
    safe_call(Request, Default, 1000).

-spec safe_call(term(), term(), pos_integer()) -> term().
safe_call(Request, Default, TimeoutMs) ->
    try gen_server:call(?MODULE, Request, TimeoutMs)
    catch
        exit:_ -> Default
    end.

-spec checkout_connection(mysql | redis, pid(), state()) ->
    {reply, {ok, lease()} | {error, unavailable | busy}, state()}.
checkout_connection(Backend, Owner, #{occupied := Occupied, leases := Leases} = State) ->
    Connections = safe_connections(Backend),
    Available = [
        Connection
     || Connection <- Connections,
        not maps:is_key({Backend, Connection}, Occupied)
    ],
    case {Connections, Available} of
        %% “没有可用连接”和“连接全部在忙”是不同的可重试故障，便于监控和上层退避。
        {[], _} -> {reply, {error, unavailable}, State};
        {_, []} -> {reply, {error, busy}, State};
        {_, _} ->
            Connection = pick(Available),
            LeaseRef = make_ref(),
            MonitorRef = erlang:monitor(process, Owner),
            LeaseInfo = #{
                backend => Backend,
                connection => Connection,
                owner => Owner,
                monitor => MonitorRef
            },
            Lease = {slg_store_lease, Backend, Connection, LeaseRef},
            {reply, {ok, Lease}, State#{
                leases => Leases#{LeaseRef => LeaseInfo},
                occupied => Occupied#{{Backend, Connection} => LeaseRef}
            }}
    end.

-spec remove_lease(reference(), state()) -> state().
remove_lease(LeaseRef, #{leases := Leases, occupied := Occupied} = State) ->
    case maps:take(LeaseRef, Leases) of
        {#{backend := Backend, connection := Connection, monitor := MonitorRef}, Remaining} ->
            _ = erlang:demonitor(MonitorRef, [flush]),
            State#{
                leases => Remaining,
                occupied => maps:remove({Backend, Connection}, Occupied)
            };
        error -> State
    end.

-spec safe_connections(mysql | redis) -> [pid()].
safe_connections(mysql) -> call_connections(slg_store_mysql_pool_sup);
safe_connections(redis) -> call_connections(slg_store_redis_pool_sup).

-spec call_connections(module()) -> [pid()].
call_connections(Module) ->
    try Module:connection_pids()
    catch
        _:_ -> []
    end.

-spec pick([pid()]) -> pid().
pick(Connections) ->
    Index = erlang:phash2({self(), erlang:unique_integer([positive])}, length(Connections)) + 1,
    lists:nth(Index, Connections).

-spec in_flight(mysql | redis, state()) -> non_neg_integer().
in_flight(Backend, State) ->
    length([
        ok
     || #{backend := LeaseBackend} <- maps:values(maps:get(leases, State)),
        LeaseBackend =:= Backend
    ]).

-spec lease_by_monitor(reference(), #{reference() => lease_info()}) -> {ok, reference()} | error.
lease_by_monitor(MonitorRef, Leases) ->
    case [LeaseRef || {LeaseRef, #{monitor := Ref}} <- maps:to_list(Leases), Ref =:= MonitorRef] of
        [LeaseRef] -> {ok, LeaseRef};
        [] -> error
    end.

-spec unavailable_health() -> map().
unavailable_health() -> #{
    enabled => true,
    mysql_connections => 0,
    redis_connections => 0,
    mysql_in_flight => 0,
    redis_in_flight => 0
}.
