-module(slg_core_config_server).
-behaviour(gen_server).

%% @doc 监督游戏配置快照的装载与清理。
%% 配置非法时让 application 启动失败，避免各业务进程在不同默认值下继续运行。

-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec init([]) -> {ok, #{path := file:filename_all()}} | {stop, term()}.
init([]) ->
    Path = config_path(),
    case slg_core_config:load(Path) of
        {ok, Config} ->
            ok = slg_core_config:put(Config),
            logger:notice("game configuration loaded", #{
                schema_version => maps:get(<<"schema_version">>, Config),
                game_version => maps:get(<<"game_version">>, Config),
                config_path => Path
            }),
            {ok, #{path => Path}};
        {error, Reason} ->
            {stop, {game_config_load_failed, Path, Reason}}
    end.

-spec handle_call(term(), gen_server:from(), map()) -> {reply, {error, unsupported}, map()}.
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

-spec handle_cast(term(), map()) -> {noreply, map()}.
handle_cast(_Request, State) -> {noreply, State}.

-spec handle_info(term(), map()) -> {noreply, map()}.
handle_info(_Info, State) -> {noreply, State}.

-spec terminate(term(), map()) -> ok.
terminate(_Reason, _State) ->
    _ = slg_core_config:erase(),
    ok.

-spec config_path() -> file:filename_all().
config_path() ->
    case application:get_env(slg_core, game_config_file, default) of
        default -> filename:join(code:priv_dir(slg_core), "game.v1.json");
        Path -> Path
    end.
