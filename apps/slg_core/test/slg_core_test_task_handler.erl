-module(slg_core_test_task_handler).
-behaviour(gen_server).

-export([start_link/2, start_link/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link(TaskType, Tag) -> start_link(TaskType, Tag, accepted).
start_link(TaskType, Tag, Response) ->
    gen_server:start(?MODULE, {TaskType, Tag, Response}, []).

init({TaskType, Tag, Response}) ->
    ok = slg_core_task_bus:subscribe(TaskType, self()),
    {ok, #{task_type => TaskType, tag => Tag, response => Response}}.

handle_call({slg_task_delivery, Task}, _From, State = #{response := Response}) ->
    {reply, Response, State#{last_task => Task}};
handle_call({set_response, Response}, _From, State) ->
    {reply, ok, State#{response => Response}};
handle_call(last_task, _From, State) -> {reply, State, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

handle_cast(_Request, State) -> {noreply, State}.
handle_info(_Info, State) -> {noreply, State}.
