-module(slg_gateway_world_request_sup).
-behaviour(supervisor).

%% @doc map.view 临时 I/O worker 的 dynamic supervisor。child 为 temporary，
%% 成功、超时、调用方断开或异常退出后都不会重启并重复只读请求。
-export([start_link/0, start_request/3]).
-export([init/1]).

-spec start_link() -> supervisor:startlink_ret().
start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

-spec start_request(pid(), binary(), [term()]) -> supervisor:startchild_ret().
start_request(ReplyTo, RequestId, Args) ->
    supervisor:start_child(?MODULE, [ReplyTo, RequestId, Args]).

-spec init([]) -> {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init([]) ->
    Child = #{id => slg_gateway_world_request,
        start => {slg_gateway_world_request, start_link, []},
        restart => temporary,
        shutdown => 1000,
        type => worker,
        modules => [slg_gateway_world_request]},
    {ok, {#{strategy => simple_one_for_one, intensity => 10, period => 10}, [Child]}}.
