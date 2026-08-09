-module(slg_account_sup).
-behaviour(supervisor).

%% @doc 账号领域监督树。密码服务持有 bcrypt 可用状态和防时序攻击用的 dummy hash。

-export([start_link/0, init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    Children = [
        #{id => slg_account_password_server,
            start => {slg_account_password_server, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [slg_account_password_server]}
    ],
    {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, Children}}.
