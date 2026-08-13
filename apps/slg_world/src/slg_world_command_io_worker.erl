-module(slg_world_command_io_worker).
-behaviour(gen_server).

%% @doc 单次世界建造事务 worker。coordinator 在 I/O 前退出则取消；已进入事务后即使
%% 回包丢失，调用方也必须以原 command_id 重试并读取 processed_commands。
-export([start_link/3]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2]).

-spec start_link(pid(), reference(), term()) -> gen_server:start_ret().
start_link(Coordinator, Ref, Operation) ->
    gen_server:start_link(?MODULE, {Coordinator, Ref, Operation}, []).

-spec init(tuple()) -> {ok, map(), {continue, execute}}.
init({Coordinator, Ref, Operation}) ->
    Monitor = erlang:monitor(process, Coordinator),
    {ok, #{coordinator => Coordinator, monitor => Monitor, ref => Ref,
        operation => Operation}, {continue, execute}}.

-spec handle_continue(execute, map()) -> {stop, normal, map()}.
handle_continue(execute, State = #{coordinator := Coordinator, monitor := Monitor,
        ref := Ref, operation := Operation}) ->
    receive
        {'DOWN', Monitor, process, Coordinator, _Reason} -> {stop, normal, State}
    after 0 ->
        Result = execute(Operation),
        Coordinator ! {slg_world_command_result, Ref, Result},
        {stop, normal, State}
    end.

handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.
handle_cast(_Request, State) -> {noreply, State}.
handle_info({'DOWN', Monitor, process, Coordinator, _Reason},
        State = #{monitor := Monitor, coordinator := Coordinator}) -> {stop, normal, State};
handle_info(_Info, State) -> {noreply, State}.

-spec execute(term()) -> {ok, map()} | {error, map()}.
execute({start_fort, PlayerId, OwnerId, Epoch, Command, Now, Plan}) ->
    Module = repository(),
    Module:start_fort(PlayerId, OwnerId, Epoch, Command, Now, Plan);
execute({complete_fort, TaskId, SchedulerOwnerId, OwnerId, Epoch, BuildingId}) ->
    Module = repository(),
    case Module:complete_fort(TaskId, SchedulerOwnerId, OwnerId, Epoch, BuildingId) of
        {ok, _} = Success -> Success;
        {error, Error} ->
            %% admission ACK 之后的失败必须使用原 scheduler claim 显式 fenced retry；
            %% 失败或旧 claim 不会覆盖已经由其他 owner 完成的 task。
            _ = slg_store_api:retry_task(TaskId, SchedulerOwnerId,
                maps:get(code, Error, world_build_completion_failed)),
            {error, Error}
    end;
execute({start_march, PlayerId, OwnerId, Epoch, Command, Now, Plan}) ->
    slg_world_march_repository:start_march(PlayerId, OwnerId, Epoch, Command, Now, Plan);
execute({plan_start_march, PlayerId, OwnerId, Epoch,
        Command = #{world_id := WorldId, start_x := SX, start_y := SY,
            target_x := TX, target_y := TY}, Now}) ->
    Rule = slg_world_config:march_rule(),
    case slg_world_march_repository:load_terrain(WorldId, {SX, SY}, {TX, TY}, Rule) of
        {ok, TerrainSnapshot} ->
            case slg_world_march:plan({SX, SY}, {TX, TY}, TerrainSnapshot, Rule) of
                {ok, Plan} -> slg_world_march_repository:start_march(
                    PlayerId, OwnerId, Epoch, Command, Now, Plan);
                {error, Code} -> {error, slg_world_error:new(validation, Code)}
            end;
        {error, Error} -> {error, Error}
    end;
execute({arrive_march, TaskId, SchedulerOwnerId, OwnerId, Epoch, MarchId}) ->
    task_operation(TaskId, SchedulerOwnerId, fun() ->
        slg_world_march_repository:arrive_march(TaskId, SchedulerOwnerId,
            OwnerId, Epoch, MarchId)
    end);
execute({confirm_march_source, TaskId, SchedulerOwnerId, OwnerId, Epoch, MarchId}) ->
    task_operation(TaskId, SchedulerOwnerId, fun() ->
        slg_world_march_repository:confirm_source(TaskId, SchedulerOwnerId,
            OwnerId, Epoch, MarchId)
    end).

-spec task_operation(binary(), binary(), fun(() -> {ok, map()} | {error, map()})) ->
    {ok, map()} | {error, map()}.
task_operation(TaskId, SchedulerOwnerId, Fun) ->
    case Fun() of
        {ok, _} = Success -> Success;
        {error, Error} ->
            _ = slg_store_api:retry_task(TaskId, SchedulerOwnerId,
                Error),
            {error, Error}
    end.

-spec repository() -> module().
repository() -> slg_world_config:command_repository_module().
