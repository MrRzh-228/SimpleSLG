-module(slg_gateway_auth_limiter).
-behaviour(gen_server).

-export([start_link/0, run/1, health/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec run(fun(() -> term())) -> term() | {error, map()}.
run(Fun) when is_function(Fun, 0) ->
    try gen_server:call(?MODULE, checkout, 1000) of
        {ok, Lease} ->
            try Fun()
            after gen_server:cast(?MODULE, {release, Lease})
            end;
        busy -> busy()
    catch
        exit:_ -> unavailable()
    end.

-spec health() -> map().
health() ->
    try gen_server:call(?MODULE, health, 1000)
    catch exit:_ -> #{status => unavailable}
    end.

init([]) ->
    {ok, #{limit => slg_gateway_config:auth_max_in_flight(), leases => #{}}}.

handle_call(checkout, {Caller, _Tag}, State = #{limit := Limit, leases := Leases})
        when map_size(Leases) < Limit ->
    Monitor = erlang:monitor(process, Caller),
    {reply, {ok, Monitor}, State#{leases := Leases#{Monitor => Caller}}};
handle_call(checkout, _From, State) -> {reply, busy, State};
handle_call(health, _From, State = #{limit := Limit, leases := Leases}) ->
    {reply, #{status => ready, limit => Limit, in_flight => map_size(Leases)}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

handle_cast({release, Lease}, State) -> {noreply, release(Lease, State)};
handle_cast(_Request, State) -> {noreply, State}.

handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State) ->
    {noreply, release(Monitor, State)};
handle_info(_Info, State) -> {noreply, State}.

-spec release(reference(), map()) -> map().
release(Lease, State = #{leases := Leases}) ->
    case maps:take(Lease, Leases) of
        {_Pid, Remaining} ->
            _ = erlang:demonitor(Lease, [flush]),
            State#{leases := Remaining};
        error -> State
    end.

-spec busy() -> {error, map()}.
busy() -> {error, #{class => retryable, code => auth_busy, retryable => true}}.

-spec unavailable() -> {error, map()}.
unavailable() -> {error, #{class => retryable, code => gateway_unavailable, retryable => true}}.
