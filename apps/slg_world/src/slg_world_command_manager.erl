-module(slg_world_command_manager).
-behaviour(gen_server).

%% @doc 世界写命令 admission owner。它只保留调用者 From、稳定 operation 与有界队列，
%% 不持有权威地块状态；所有 MySQL I/O 都在受监督 worker，callback 始终可响应 health。
-export([start_link/0, submit/1, health/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec submit(term()) -> {ok, map()} | {error, map()}.
submit(Operation) ->
    try gen_server:call(?MODULE, {submit, Operation}, slg_world_config:command_timeout_ms()) of
        Reply -> Reply
    catch exit:_ -> {error, slg_world_error:new(retryable, world_command_timeout, true)}
    end.

-spec health() -> map().
health() ->
    try gen_server:call(?MODULE, health, 1000)
    catch exit:_ -> #{status => unavailable, in_flight => 0, pending => 0}
    end.

-spec init([]) -> {ok, map()}.
init([]) -> {ok, #{queue => queue:new(), in_flight => #{}}}.

handle_call(health, _From, State) ->
    {reply, #{status => ready, in_flight => map_size(maps:get(in_flight, State)),
        pending => queue:len(maps:get(queue, State))}, State};
handle_call({submit, Operation}, From, State) ->
    Total = map_size(maps:get(in_flight, State)) + queue:len(maps:get(queue, State)),
    Limit = slg_world_config:command_max_in_flight() + slg_world_config:command_max_pending(),
    case Total < Limit of
        true -> {noreply, pump(State#{queue := queue:in({From, Operation},
            maps:get(queue, State))})};
        false -> {reply, {error, slg_world_error:new(retryable,
            world_command_busy, true)}, State}
    end;
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

handle_cast(_Request, State) -> {noreply, State}.

handle_info({slg_world_command_result, Ref, Result}, State) ->
    case take_job(Ref, State) of
        {ok, #{from := From}, State1} -> gen_server:reply(From, Result), {noreply, pump(State1)};
        error -> {noreply, State}
    end;
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, State) ->
    case take_job_by_monitor(Monitor, State) of
        {ok, #{from := From}, State1} ->
            gen_server:reply(From, {error, slg_world_error:new(retryable,
                world_command_worker_failed, true)}),
            {noreply, pump(State1)};
        error -> {noreply, State}
    end;
handle_info(_Info, State) -> {noreply, State}.

terminate(_Reason, State) ->
    maps:foreach(fun(_Ref, #{from := From, monitor := Monitor}) ->
        _ = erlang:demonitor(Monitor, [flush]),
        gen_server:reply(From, {error, slg_world_error:new(retryable,
            world_command_unavailable, true)})
    end, maps:get(in_flight, State)),
    ok.

-spec pump(map()) -> map().
pump(State = #{in_flight := InFlight, queue := Queue}) ->
    case map_size(InFlight) < slg_world_config:command_max_in_flight() of
        false -> State;
        true ->
            case queue:out(Queue) of
                {empty, _} -> State;
                {{value, {From, Operation}}, Rest} ->
                    Ref = make_ref(),
                    case slg_world_command_io_sup:start_task(self(), Ref, Operation) of
                        {ok, Pid} ->
                            Monitor = erlang:monitor(process, Pid),
                            pump(State#{queue := Rest, in_flight := InFlight#{Ref =>
                                #{from => From, pid => Pid, monitor => Monitor}}});
                        {error, _Reason} ->
                            gen_server:reply(From, {error, slg_world_error:new(retryable,
                                world_command_worker_unavailable, true)}),
                            pump(State#{queue := Rest})
                    end
            end
    end.

-spec take_job(reference(), map()) -> {ok, map(), map()} | error.
take_job(Ref, State = #{in_flight := InFlight}) ->
    case maps:take(Ref, InFlight) of
        {Job = #{monitor := Monitor}, Rest} ->
            _ = erlang:demonitor(Monitor, [flush]),
            {ok, Job, State#{in_flight := Rest}};
        error -> error
    end.

-spec take_job_by_monitor(reference(), map()) -> {ok, map(), map()} | error.
take_job_by_monitor(Monitor, State = #{in_flight := InFlight}) ->
    case [{Ref, Job} || {Ref, Job = #{monitor := Stored}} <- maps:to_list(InFlight),
            Stored =:= Monitor] of
        [{Ref, Job}] -> {ok, Job, State#{in_flight := maps:remove(Ref, InFlight)}};
        [] -> error
    end.
