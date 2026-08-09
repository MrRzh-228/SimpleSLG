-module(slg_account_password_server).
-behaviour(gen_server).

%% @doc 管理密码服务 readiness 与固定 dummy hash。
%% 当前 bcrypt NIF 不支持 Windows：应用仍可启动并失败关闭；Linux/release 中显式启动 bcrypt。

-export([start_link/0, ready/0, dummy_hash/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start_link() -> gen_server:start_ret().
start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec ready() -> boolean().
ready() ->
    try gen_server:call(?MODULE, ready, 1000)
    catch exit:_ -> false
    end.

-spec dummy_hash() -> {ok, binary()} | {error, unavailable}.
dummy_hash() -> gen_server:call(?MODULE, dummy_hash, 1000).

init([]) ->
    {ok, initialize()}.

handle_call(ready, _From, State) -> {reply, maps:get(status, State) =:= ready, State};
handle_call(dummy_hash, _From, #{status := ready, dummy_hash := Hash} = State) ->
    {reply, {ok, Hash}, State};
handle_call(dummy_hash, _From, State) -> {reply, {error, unavailable}, State};
handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.

handle_cast(_Request, State) -> {noreply, State}.
handle_info(_Info, State) -> {noreply, State}.
terminate(_Reason, _State) -> ok.

-spec initialize() -> map().
initialize() ->
    case bcrypt_supported() of
        true ->
            try
                %% dummy hash 只在启动时生成一次，避免每次不存在账号登录都额外生成 salt。
                {ok, _} = application:ensure_all_started(bcrypt),
                {ok, Salt} = bcrypt:gen_salt(slg_account_config:bcrypt_log_rounds()),
                {ok, Hash} = bcrypt:hashpw(crypto:strong_rand_bytes(32), Salt),
                #{status => ready, dummy_hash => list_to_binary(Hash)}
            catch
                _:_ -> #{status => unavailable}
            end;
        false -> #{status => unavailable}
    end.

-spec bcrypt_supported() -> boolean().
bcrypt_supported() ->
    case os:type() of
        {win32, _} -> false;
        _ -> true
    end.
